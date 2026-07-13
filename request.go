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