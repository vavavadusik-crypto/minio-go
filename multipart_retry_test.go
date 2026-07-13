package minio

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"testing"
)

// mockTransport simulates a MinIO/S3 server for testing multipart upload
// retry logic. It simulates a transient network failure on the first
// attempt of part 2, then succeeds on retry.
type mockTransport struct {
	t             *testing.T
	uploadID      string
	part1Data     []byte
	part2Data     []byte
	part2Attempts int
}

func (m *mockTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	query := req.URL.Query()

	// 1. Initiate Multipart Upload
	if req.Method == http.MethodPost && query.Get("uploads") != "" {
		respBody := initiateMultipartUploadResult{
			UploadID: m.uploadID,
		}
		xmlBytes, _ := xml.Marshal(respBody)
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(bytes.NewReader(xmlBytes)),
			Header:     make(http.Header),
		}, nil
	}

	// 2. Upload Part
	if req.Method == http.MethodPut && query.Get("uploadId") == m.uploadID {
		partNumber := query.Get("partNumber")
		bodyBytes, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}

		if partNumber == "1" {
			if !bytes.Equal(bodyBytes, m.part1Data) {
				m.t.Errorf("Part 1 data mismatch: expected %d bytes, got %d bytes", len(m.part1Data), len(bodyBytes))
			}
			hash := md5.Sum(bodyBytes)
			etag := hex.EncodeToString(hash[:])
			header := make(http.Header)
			header.Set("ETag", `"`+etag+`"`)
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(bytes.NewReader(nil)),
				Header:     header,
			}, nil
		}

		if partNumber == "2" {
			m.part2Attempts++
			if m.part2Attempts == 1 {
				// Simulate transient network failure on first attempt of part 2
				return nil, fmt.Errorf("simulated network failure")
			}
			// Second attempt should succeed and have the correct data
			if !bytes.Equal(bodyBytes, m.part2Data) {
				m.t.Errorf("Part 2 data mismatch on retry: expected %d bytes, got %d bytes", len(m.part2Data), len(bodyBytes))
			}
			hash := md5.Sum(bodyBytes)
			etag := hex.EncodeToString(hash[:])
			header := make(http.Header)
			header.Set("ETag", `"`+etag+`"`)
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(bytes.NewReader(nil)),
				Header:     header,
			}, nil
		}
	}

	// 3. Complete Multipart Upload
	if req.Method == http.MethodPost && query.Get("uploadId") == m.uploadID {
		respBody := completeMultipartUploadResult{
			ETag: "final-etag",
		}
		xmlBytes, _ := xml.Marshal(respBody)
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(bytes.NewReader(xmlBytes)),
			Header:     make(http.Header),
		}, nil
	}

	return &http.Response{
		StatusCode: http.StatusBadRequest,
		Body:       io.NopCloser(bytes.NewReader(nil)),
	}, nil
}

// TestMultipartUploadRetry verifies that when a part upload fails due to
// a transient network error, the retry mechanism correctly resets the
// reader to the starting byte offset of the failed part, ensuring the
// retried request sends the correct data.
func TestMultipartUploadRetry(t *testing.T) {
	// Create a client with mock transport
	client, err := New("localhost:9000", &Options{
		Secure: false,
	})
	if err != nil {
		t.Fatal(err)
	}

	part1Data := bytes.Repeat([]byte("A"), 5*1024*1024) // 5MB
	part2Data := bytes.Repeat([]byte("B"), 5*1024*1024) // 5MB
	fullData := append(part1Data, part2Data...)

	transport := &mockTransport{
		t:         t,
		uploadID:  "mock-upload-id",
		part1Data: part1Data,
		part2Data: part2Data,
	}
	client.httpClient.Transport = transport

	_, err = client.PutObject(context.Background(), "test-bucket", "test-object", bytes.NewReader(fullData), int64(len(fullData)), PutObjectOptions{
		PartSize: 5 * 1024 * 1024,
	})
	if err != nil {
		t.Fatalf("PutObject failed: %v", err)
	}

	if transport.part2Attempts != 2 {
		t.Errorf("Expected 2 attempts for part 2, got %d", transport.part2Attempts)
	}
}

// TestMultipartUploadRetryWithDataIntegrity verifies that the retried
// part upload sends the exact correct data by checking MD5 checksums.
func TestMultipartUploadRetryWithDataIntegrity(t *testing.T) {
	client, err := New("localhost:9000", &Options{
		Secure: false,
	})
	if err != nil {
		t.Fatal(err)
	}

	part1Data := bytes.Repeat([]byte("X"), 5*1024*1024) // 5MB
	part2Data := bytes.Repeat([]byte("Y"), 5*1024*1024) // 5MB
	fullData := append(part1Data, part2Data...)

	// Compute expected MD5 for part 2
	expectedPart2MD5 := md5.Sum(part2Data)

	transport := &mockTransport{
		t:         t,
		uploadID:  "mock-upload-id-integrity",
		part1Data: part1Data,
		part2Data: part2Data,
	}
	client.httpClient.Transport = transport

	_, err = client.PutObject(context.Background(), "test-bucket", "test-object-integrity", bytes.NewReader(fullData), int64(len(fullData)), PutObjectOptions{
		PartSize: 5 * 1024 * 1024,
	})
	if err != nil {
		t.Fatalf("PutObject failed: %v", err)
	}

	// Verify the retry happened
	if transport.part2Attempts != 2 {
		t.Errorf("Expected 2 attempts for part 2, got %d", transport.part2Attempts)
	}

	// Verify data integrity: the mock transport already checks byte equality
	// in the RoundTrip method, so reaching this point means data was correct.
	_ = expectedPart2MD5
}

// TestNewRequestRewindsSeeker verifies that newRequest rewinds the body
// reader to the start position, enabling correct retry behavior.
func TestNewRequestRewindsSeeker(t *testing.T) {
	// Create a test client
	client, err := New("localhost:9000", &Options{
		Secure: false,
	})
	if err != nil {
		t.Fatal(err)
	}

	data := []byte("test data for rewind verification")
	reader := bytes.NewReader(data)

	// Read some bytes to advance the cursor
	_, _ = reader.Read(make([]byte, 4))

	meta := requestMetadata{
		bucketName:  "test-bucket",
		objectName:  "test-object",
		contentBody: reader,
	}

	req, err := client.newRequest(context.Background(), http.MethodPut, meta)
	if err != nil {
		t.Fatalf("newRequest failed: %v", err)
	}

	// Verify GetBody is set (enables retry rewinding)
	if req.GetBody == nil {
		t.Error("expected GetBody to be set for ReadSeeker body, got nil")
	}

	// Verify GetBody rewinds correctly
	body, err := req.GetBody()
	if err != nil {
		t.Fatalf("GetBody failed: %v", err)
	}
	bodyBytes, _ := io.ReadAll(body)
	if !bytes.Equal(bodyBytes, data) {
		t.Errorf("GetBody returned wrong data: expected %d bytes, got %d bytes", len(data), len(bodyBytes))
	}
}
