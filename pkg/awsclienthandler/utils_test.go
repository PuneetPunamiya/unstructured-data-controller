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

package awsclienthandler

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAWSConfigJSONOmitsSecrets(t *testing.T) {
	encoded, err := json.Marshal(AWSConfig{
		Region:          "us-east-1",
		AccessKeyID:     "access-key-id",
		SecretAccessKey: "secret-access-key-value",
		SessionToken:    "session-token-value",
	})
	require.NoError(t, err)

	assert.Contains(t, string(encoded), `"region":"us-east-1"`)
	assert.Contains(t, string(encoded), `"accessKeyId":"access-key-id"`)
	assert.NotContains(t, string(encoded), "secret-access-key-value")
	assert.NotContains(t, string(encoded), "session-token-value")
}
