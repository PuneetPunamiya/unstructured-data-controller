/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package filestore

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/redhat-data-and-ai/unstructured-data-controller/pkg/awsclienthandler"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

type FileStore struct {
	// all files will be stored relative to this root, accessed through openRoot
	root string
	// s3 client to connect to S3
	s3Client *s3.Client
	// s3 bucket to store files
	s3Bucket string
	// file locks
	localFileLocks sync.Map
	s3FileLocks    sync.Map
}

// New creates a new FileStore instance, examples:
// rootPath: /var/lib/unstructured/
// s3Bucket: unstructured-data-bucket
func New(_ context.Context, rootPath string, s3Bucket string) (*FileStore, error) {
	if err := os.MkdirAll(rootPath, 0o750); err != nil {
		return nil, fmt.Errorf("failed to create cache directory %s: %w", rootPath, err)
	}

	// generate s3 client
	s3Client, err := awsclienthandler.GetFileStoreS3Client()
	if err != nil {
		return nil, err
	}

	return &FileStore{
		root:     rootPath,
		s3Client: s3Client,
		s3Bucket: s3Bucket,
	}, nil
}

// openRoot opens the cache directory as an os.Root. Paths are partly built from
// source object keys, so one that resolves outside the cache must fail. Callers
// filepath.Clean the path first: os.Root walks ".." through real directories,
// unlike the lexical filepath.Join this cache has always used.
func (fs *FileStore) openRoot() (*os.Root, error) {
	root, err := os.OpenRoot(fs.root)
	if err != nil {
		return nil, fmt.Errorf("opening cache directory %s: %w", fs.root, err)
	}
	return root, nil
}

// Store locally and then to S3
func (fs *FileStore) Store(ctx context.Context, path string, data []byte) (err error) {
	logger := log.FromContext(ctx)

	localPath := filepath.Join(fs.root, path)
	s3Path := path

	// acquire both the locks first
	fs.lockFile(localPath, s3Path)
	defer fs.unlockFile(localPath, s3Path)

	cachePath := filepath.Clean(path)
	root, err := fs.openRoot()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, root.Close()) }()

	// first, we need to recursively create the directories before writing the file
	if err := root.MkdirAll(filepath.Dir(cachePath), 0o750); err != nil {
		return err
	}

	// write to local filesystem
	logger.Info("writing file to local filesystem", "path", localPath)
	if err := writeFileAtomic(root, cachePath, data); err != nil {
		return err
	}

	// upload to S3
	logger.Info("uploading file to S3", "path", s3Path)
	_, err = fs.s3Client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(fs.s3Bucket),
		Key:    aws.String(s3Path),
		Body:   bytes.NewReader(data),
	})
	if err != nil {
		// if we are not able to store in s3, then also delete the local file
		logger.Error(err, "failed to store file in S3, deleting local file", "path", localPath)
		if removeErr := root.Remove(cachePath); removeErr != nil {
			return removeErr
		}
		return err
	}
	logger.Info("successfully stored file in S3", "path", s3Path)
	return nil
}

// please acquire the lock before calling this function
// this only checks if the file exists and is not a directory
// this function is used to check if the file exists in the local cache
func fileExistsInCache(root *os.Root, path string) (bool, error) {
	// check if the file exists locally
	info, err := root.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			// if the file does not exist locally, return false
			return false, nil
		}
		// this is a legit error, return it
		return false, err
	}

	// make sure the path is not a directory
	if info.IsDir() {
		return false, fmt.Errorf("path is a directory: %s", filepath.Join(root.Name(), path))
	}

	// file exists locally, return true
	return true, nil
}

// make sure to acquire the locks before calling this function
func (fs *FileStore) fileExistsInS3(ctx context.Context, path string) (bool, error) {
	s3Path := path

	s3PathExists, err := awsclienthandler.ObjectExists(ctx, fs.s3Client, fs.s3Bucket, s3Path)
	if err != nil {
		return false, err
	}
	return s3PathExists, nil
}

func (fs *FileStore) Exists(ctx context.Context, path string) (_ bool, err error) {
	localPath := filepath.Join(fs.root, path)
	s3Path := path

	// acquire both the locks first
	fs.lockFile(localPath, s3Path)
	defer fs.unlockFile(localPath, s3Path)

	cachePath := filepath.Clean(path)
	root, err := fs.openRoot()
	if err != nil {
		return false, err
	}
	defer func() { err = errors.Join(err, root.Close()) }()

	// check if the file exists locally
	exists, err := fileExistsInCache(root, cachePath)
	if err != nil {
		return false, err
	}
	if exists {
		return true, nil
	}

	// file does not exist locally, try to retrieve from S3
	return fs.fileExistsInS3(ctx, path)
}

// Try to retrieve from local filesystem first, if not found, try to retrieve from S3
// if the file is found in S3, it will be stored in the local cache as well
func (fs *FileStore) Retrieve(ctx context.Context, path string) (_ []byte, err error) {
	localPath := filepath.Join(fs.root, path)
	s3Path := path

	// acquire both the locks first
	fs.lockFile(localPath, s3Path)
	defer fs.unlockFile(localPath, s3Path)

	cachePath := filepath.Clean(path)
	root, err := fs.openRoot()
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, root.Close()) }()

	existsInCache, err := fileExistsInCache(root, cachePath)
	if err != nil {
		return nil, err
	}
	if existsInCache {
		return root.ReadFile(cachePath)
	}

	// file does not exist locally, try to retrieve from S3
	existsInS3, err := fs.fileExistsInS3(ctx, path)
	if err != nil {
		return nil, err
	}
	if !existsInS3 {
		return nil, fmt.Errorf("file does not exist: %s", localPath)
	}

	s3Object, err := fs.s3Client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(fs.s3Bucket),
		Key:    aws.String(path),
	})
	if err != nil {
		return nil, err
	}

	data, err := io.ReadAll(s3Object.Body)
	if err != nil {
		return nil, err
	}

	// write to local filesystem
	if err := root.MkdirAll(filepath.Dir(cachePath), 0o750); err != nil {
		return nil, err
	}
	if err := writeFileAtomic(root, cachePath, data); err != nil {
		return nil, err
	}

	return data, nil
}

// writeFileAtomic writes data to a temporary file beside path in root and
// renames it into place. The locks are per FileStore and each reconcile has its
// own, so without this a concurrent reader of the shared cache could see a
// partial file.
func writeFileAtomic(root *os.Root, path string, data []byte) (err error) {
	// os.Root has no CreateTemp; O_EXCL turns a name collision into an error.
	tmpPath := path + ".tmp-" + rand.Text()
	tmp, err := root.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer func() {
		if err == nil {
			return
		}
		removeErr := root.Remove(tmpPath)
		if removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			err = errors.Join(err, removeErr)
		}
	}()

	if _, err = tmp.Write(data); err != nil {
		return errors.Join(err, tmp.Close())
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	return root.Rename(tmpPath, path)
}

func (fs *FileStore) GetFileURL(ctx context.Context, path string) (string, error) {
	s3Path := path
	return awsclienthandler.GetPresignedURL(ctx, fs.s3Client, fs.s3Bucket, s3Path)
}

func (fs *FileStore) Delete(ctx context.Context, path string) (err error) {
	localPath := filepath.Join(fs.root, path)
	s3Path := path

	// acquire both the locks first
	fs.lockFile(localPath, s3Path)
	defer fs.unlockFile(localPath, s3Path)

	cachePath := filepath.Clean(path)
	root, err := fs.openRoot()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, root.Close()) }()

	// delete from local filesystem
	err = root.Remove(cachePath)
	// if the file does not exist, ignore it and move on to delete from S3
	if err != nil && !os.IsNotExist(err) {
		return err
	}

	// delete from S3
	_, err = fs.s3Client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(fs.s3Bucket),
		Key:    aws.String(s3Path),
	})
	if err != nil {
		var notFound *s3types.NotFound
		if errors.As(err, &notFound) {
			return fmt.Errorf("file does not exist: %s", localPath)
		}
		return err
	}

	return nil
}

// Note: this function is not thread safe and is prone to race conditions
// as we do not have directory level locks implemented
func (fs *FileStore) ListFilesInPath(ctx context.Context, path string) ([]string, error) {
	objects, err := awsclienthandler.ListObjectsInPrefix(ctx, fs.s3Client, fs.s3Bucket, path)
	if err != nil {
		return nil, err
	}

	slices.SortStableFunc(objects, func(a, b s3types.Object) int {
		return cmp.Compare(aws.ToInt64(a.Size), aws.ToInt64(b.Size))
	})

	files := []string{}
	for _, object := range objects {
		files = append(files, *object.Key)
	}
	return files, nil
}

func (fs *FileStore) lockLocalFile(path string) {
	// if this is the first time we're locking this file, create a new mutex
	// LoadOrStore will take care of initializing the mutex if not already present
	mutex, _ := fs.localFileLocks.LoadOrStore(path, &sync.Mutex{})
	mutex.(*sync.Mutex).Lock()
}

func (fs *FileStore) unlockLocalFile(path string) {
	// we should not be using LoadOrStore because we expect the mutex to be present
	// but well, just in case
	mutex, _ := fs.localFileLocks.LoadOrStore(path, &sync.Mutex{})
	mutex.(*sync.Mutex).Unlock()
}

func (fs *FileStore) lockS3File(path string) {
	mutex, _ := fs.s3FileLocks.LoadOrStore(path, &sync.Mutex{})
	mutex.(*sync.Mutex).Lock()
}

func (fs *FileStore) unlockS3File(path string) {
	mutex, _ := fs.s3FileLocks.LoadOrStore(path, &sync.Mutex{})
	mutex.(*sync.Mutex).Unlock()
}

func (fs *FileStore) lockFile(localPath, s3Path string) {
	fs.lockLocalFile(localPath)
	fs.lockS3File(s3Path)
}

func (fs *FileStore) unlockFile(localPath, s3Path string) {
	fs.unlockLocalFile(localPath)
	fs.unlockS3File(s3Path)
}
