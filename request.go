/*
 * MinIO Go Library for Amazon S3 Compatible Cloud Storage
 * Copyright 2015-2017 MinIO, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package minio

import (
	"context"
	"io"
	"net/http"
	"net/url"
)

// newRequest - instantiate a new HTTP request.
//
// When the request body implements io.ReadSeeker, the body is rewound to
// the start position before the request is created, and a GetBody function
// is set on the http.Request. This ensures that on transient network
// failures, the Go net/http client (or our retry layer) can rewind the
// reader to the correct offset and resend the full part payload, preventing
// data corruption, shifted offsets, or MD5/Signature mismatch errors
// during multipart upload retries.
func (c Client) newRequest(ctx context.Context, method string, metadata requestMetadata) (*http.Request, error) {
	// If no method is specified default to GET.
	if method == "" {
		method = http.MethodGet
	}

	// User agent value.
	userAgent := c.userAgent

	// Get resources destinations.
	targetURL, err := c.makeTargetURL(metadata.bucketName, metadata.objectName, metadata.bucketLocation, metadata.isDelMarker, metadata.queryValues)
	if err != nil {
		return nil, err
	}

	// Get body.
	body := metadata.contentBody
	if body != nil {
		// If the body is a ReadSeeker, rewind it to the start position.
		// This is critical for multipart upload retries: when a part upload
		// fails due to a transient error, the retry mechanism needs to
		// re-read the part data from the beginning. Without this rewind,
		// the retried request would send 0 bytes or incorrect offset bytes,
		// leading to SignatureDoesNotMatch or BadDigest errors.
		if seeker, ok := body.(io.ReadSeeker); ok {
			if _, err := seeker.Seek(0, io.SeekStart); err != nil {
				return nil, err
			}
		}
	}

	// Create request.
	req, err := http.NewRequestWithContext(ctx, method, targetURL.String(), body)
	if err != nil {
		return nil, err
	}

	// Set GetBody so the Go net/http client can automatically rewind the
	// body on redirect/retry. This is essential for multipart upload retry
	// logic: when a part upload fails and is retried, the HTTP client calls
	// GetBody to get a fresh reader positioned at the start of the part data.
	// Without GetBody, the retried request would attempt to read from the
	// current (EOF) position of the already-consumed body, resulting in
	// empty or corrupted part data being sent.
	if body != nil {
		if seeker, ok := body.(io.ReadSeeker); ok {
			req.GetBody = func() (io.ReadCloser, error) {
				if _, err := seeker.Seek(0, io.SeekStart); err != nil {
					return nil, err
				}
				return io.NopCloser(seeker), nil
			}
		}
	}

	// Set headers.
	for k, v := range metadata.customHeader {
		req.Header.Set(k, v)
	}

	// Set user agent.
	req.Header.Set("User-Agent", userAgent)

	// Set content length if specified.
	if metadata.contentLength > 0 {
		req.ContentLength = metadata.contentLength
	}

	// Set content MD5 if specified.
	if metadata.contentMD5Base64 != "" {
		req.Header.Set("Content-MD5", metadata.contentMD5Base64)
	}

	// Set content SHA256 if specified.
	if metadata.contentSHA256Hex != "" {
		req.Header.Set("X-Amz-Content-Sha256", metadata.contentSHA256Hex)
	}

	// Set host header.
	req.Host = targetURL.Host

	return req, nil
}
