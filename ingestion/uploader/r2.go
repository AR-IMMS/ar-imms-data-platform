package uploader

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// R2Config configures Cloudflare R2 (S3-compatible) object storage for Parquet flushes.
type R2Config struct {
	Endpoint        string
	Bucket          string
	AccessKeyID     string
	SecretAccessKey string
	Prefix          string
	HTTPClient      *http.Client // optional custom HTTP client (used in tests)
}

// Validate checks that required R2 configuration fields are non-empty.
func (c R2Config) Validate() error {
	var missing []string
	if strings.TrimSpace(c.Endpoint) == "" {
		missing = append(missing, "endpoint")
	}
	if strings.TrimSpace(c.Bucket) == "" {
		missing = append(missing, "bucket")
	}
	if strings.TrimSpace(c.AccessKeyID) == "" {
		missing = append(missing, "access_key_id")
	}
	if strings.TrimSpace(c.SecretAccessKey) == "" {
		missing = append(missing, "secret_access_key")
	}
	if len(missing) > 0 {
		return fmt.Errorf("uploader: incomplete R2 config (missing: %s)", strings.Join(missing, ", "))
	}
	return nil
}

// R2Uploader implements Uploader for Cloudflare R2 S3-compatible buckets.
type R2Uploader struct {
	cfg    R2Config
	client *s3.Client
}

// NewR2Uploader validates R2Config and constructs an S3-compatible R2Uploader.
func NewR2Uploader(cfg R2Config) (*R2Uploader, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg.Prefix = strings.Trim(cfg.Prefix, "/")

	opts := s3.Options{
		Region:       "auto",
		BaseEndpoint: aws.String(strings.TrimRight(cfg.Endpoint, "/")),
		UsePathStyle: true,
		Credentials:  credentials.NewStaticCredentialsProvider(cfg.AccessKeyID, cfg.SecretAccessKey, ""),
	}
	if cfg.HTTPClient != nil {
		opts.HTTPClient = cfg.HTTPClient
	}
	return &R2Uploader{
		cfg:    cfg,
		client: s3.New(opts),
	}, nil
}

func (r *R2Uploader) keyFor(relPath string) (string, error) {
	cleaned := strings.TrimLeft(relPath, "/")
	if cleaned == "" || strings.Contains(cleaned, "..") || strings.Contains(cleaned, "\\") {
		return "", fmt.Errorf("%w: %s", ErrInvalidPath, relPath)
	}
	if r.cfg.Prefix != "" {
		return r.cfg.Prefix + "/" + cleaned, nil
	}
	return cleaned, nil
}

func isS3NotFound(err error) bool {
	var respErr *smithyhttp.ResponseError
	if errors.As(err, &respErr) && respErr.HTTPStatusCode() == http.StatusNotFound {
		return true
	}
	return false
}

func (r *R2Uploader) Read(ctx context.Context, relPath string) ([]byte, error) {
	key, err := r.keyFor(relPath)
	if err != nil {
		return nil, err
	}
	out, err := r.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(r.cfg.Bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		if isS3NotFound(err) {
			return nil, fmt.Errorf("%w: %s", ErrNotFound, relPath)
		}
		return nil, fmt.Errorf("uploader: R2 GetObject %s: %w", key, err)
	}
	defer out.Body.Close()
	return io.ReadAll(out.Body)
}

func (r *R2Uploader) WriteAtomic(ctx context.Context, relPath string, data []byte) (string, error) {
	key, err := r.keyFor(relPath)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	shaHex := hex.EncodeToString(sum[:])

	_, err = r.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(r.cfg.Bucket),
		Key:           aws.String(key),
		Body:          bytes.NewReader(data),
		ContentLength: aws.Int64(int64(len(data))),
		ContentType:   aws.String("application/vnd.apache.parquet"),
	})
	if err != nil {
		return "", fmt.Errorf("uploader: R2 PutObject %s: %w", key, err)
	}
	return shaHex, nil
}

func (r *R2Uploader) Exists(ctx context.Context, relPath string) (bool, error) {
	key, err := r.keyFor(relPath)
	if err != nil {
		return false, err
	}
	_, err = r.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(r.cfg.Bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		if isS3NotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("uploader: R2 HeadObject %s: %w", key, err)
	}
	return true, nil
}
