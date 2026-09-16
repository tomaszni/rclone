//go:build !plan9 && !solaris && !js

package oracleobjectstorage

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ncw/swift/v2"
	"github.com/oracle/oci-go-sdk/v65/objectstorage"
	"github.com/rclone/rclone/fs"
)

// ------------------------------------------------------------
// Implement Copier is an optional interfaces for Fs
//------------------------------------------------------------

// Copy src to this remote using server-side copy operations.
// This is stored with the remote path given
// It returns the destination Object and a possible error
// Will only be called if src.Fs().Name() == f.Name()
// If it isn't possible then return fs.ErrorCantCopy
func (f *Fs) Copy(ctx context.Context, src fs.Object, remote string) (fs.Object, error) {
	// fs.Debugf(f, "copying %v to %v", src.Remote(), remote)
	srcObj, ok := src.(*Object)
	if !ok {
		// fs.Debugf(src, "Can't copy - not same remote type")
		return nil, fs.ErrorCantCopy
	}
	var metadata fs.Metadata
	if fs.GetConfig(ctx).Metadata {
		var err error
		metadata, _, err = f.copyMetadata(ctx, srcObj)
		if err != nil {
			return nil, err
		}
	}
	// Temporary Object under construction
	dstObj := &Object{
		fs:     f,
		remote: remote,
	}
	err := f.copy(ctx, srcObj, dstObj, metadata)
	if err != nil {
		return nil, err
	}
	return f.NewObject(ctx, remote)
}

// ------------------------------------------------------------
// Implement Mover is an optional interface for Fs
//------------------------------------------------------------

// Move src to this remote using server-side rename operations.
//
// This is stored with the remote path given.
// It returns the destination Object and a possible error.
// Will only be called if src.Fs().Name() == f.Name().
// If it isn't possible then return fs.ErrorCantMove.
func (f *Fs) Move(ctx context.Context, src fs.Object, remote string) (fs.Object, error) {
	srcObj, ok := src.(*Object)
	if !ok {
		return nil, fs.ErrorCantMove
	}
	srcBucket, srcPath := srcObj.split()
	dstBucket, dstPath := f.split(remote)
	if srcBucket != dstBucket {
		return nil, fs.ErrorCantMove
	}
	if fs.GetConfig(ctx).Metadata {
		_, changed, err := f.copyMetadata(ctx, srcObj)
		if err != nil {
			if errors.Is(err, fs.ErrorCantCopy) {
				return nil, fs.ErrorCantMove
			}
			return nil, err
		}
		if changed {
			// OCI RenameObject cannot change metadata.
			return nil, fs.ErrorCantMove
		}
	}
	err := f.renameObject(ctx, srcBucket, srcPath, dstPath)
	if err != nil {
		return nil, err
	}
	return f.NewObject(ctx, remote)
}

// renameObject renames sourceName to newName in bucketName.
func (f *Fs) renameObject(ctx context.Context, bucketName, sourceName, newName string) error {
	req := objectstorage.RenameObjectRequest{
		NamespaceName: new(f.opt.Namespace),
		BucketName:    new(bucketName),
		RenameObjectDetails: objectstorage.RenameObjectDetails{
			SourceName: new(sourceName),
			NewName:    new(newName),
		},
	}
	var resp objectstorage.RenameObjectResponse
	err := f.pacer.Call(func() (bool, error) {
		var err error
		resp, err = f.srv.RenameObject(ctx, req)
		return shouldRetry(ctx, resp.HTTPResponse(), err)
	})
	if err != nil {
		return err
	}
	return nil
}

// copy copies srcObj to dstObj using OCI CopyObject.
func (f *Fs) copy(ctx context.Context, srcObj *Object, dstObj *Object, metadata fs.Metadata) (err error) {
	srcBucket, srcPath := srcObj.split()
	dstBucket, dstPath := dstObj.split()
	if dstBucket != srcBucket {
		exists, err := f.bucketExists(ctx, dstBucket)
		if err != nil {
			return err
		}
		if !exists {
			err = f.makeBucket(ctx, dstBucket)
			if err != nil {
				return err
			}
		}
	}
	copyObjectDetails := objectstorage.CopyObjectDetails{
		SourceObjectName:          new(srcPath),
		DestinationRegion:         new(dstObj.fs.opt.Region),
		DestinationNamespace:      new(dstObj.fs.opt.Namespace),
		DestinationBucket:         new(dstBucket),
		DestinationObjectName:     new(dstPath),
		DestinationObjectMetadata: metadataWithOpcPrefix(metadata),
	}
	req := objectstorage.CopyObjectRequest{
		NamespaceName:     new(srcObj.fs.opt.Namespace),
		BucketName:        new(srcBucket),
		CopyObjectDetails: copyObjectDetails,
	}
	useBYOKCopyObject(f, &req)
	var resp objectstorage.CopyObjectResponse
	err = f.pacer.Call(func() (bool, error) {
		resp, err = f.srv.CopyObject(ctx, req)
		return shouldRetry(ctx, resp.HTTPResponse(), err)
	})
	if err != nil {
		return err
	}
	workRequestID := resp.OpcWorkRequestId
	timeout := time.Duration(f.opt.CopyTimeout)
	dstName := dstObj.String()
	// https://docs.oracle.com/en-us/iaas/Content/Object/Tasks/copyingobjects.htm
	// To enable server side copy object, customers will have to
	// grant policy to objectstorage service to manage object-family
	// Allow service objectstorage-<region_identifier> to manage object-family in tenancy
	// Another option to avoid the policy is to download and reupload the file.
	// This download upload will work for maximum file size limit of 5GB
	err = copyObjectWaitForWorkRequest(ctx, workRequestID, dstName, timeout, f.srv)
	if err != nil {
		return err
	}
	return err
}

// copyMetadata returns metadata which OCI CopyObject can replace and whether it differs from the source.
func (f *Fs) copyMetadata(ctx context.Context, src *Object) (metadata fs.Metadata, changed bool, err error) {
	metadata, err = fs.GetMetadataOptions(ctx, f, src, fs.MetadataAsOpenOptions(ctx))
	if err != nil {
		return nil, false, fmt.Errorf("failed to read metadata from source object: %w", err)
	}
	sourceMetadata, err := src.Metadata(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("failed to read source metadata: %w", err)
	}
	changed = !metadataEqual(metadata, sourceMetadata)
	for _, key := range []string{
		"cache-control",
		"content-disposition",
		"content-encoding",
		"content-language",
		"content-type",
	} {
		if metadata[key] != sourceMetadata[key] {
			// OCI CopyObject cannot change HTTP metadata headers.
			return nil, true, fs.ErrorCantCopy
		}
		delete(metadata, key)
	}
	modTime := src.ModTime(ctx)
	if mtime, ok := metadata[metaMtime]; ok {
		if parsed, err := time.Parse(time.RFC3339Nano, mtime); err == nil {
			modTime = parsed
		} else {
			fs.Debugf(src, "failed to parse metadata %s: %q: %v", metaMtime, mtime, err)
		}
	}
	metadata[metaMtime] = swift.TimeToFloatString(modTime)
	return metadata, changed, nil
}

// metadataEqual reports whether a and b contain the same metadata.
func metadataEqual(a, b fs.Metadata) bool {
	if len(a) != len(b) {
		return false
	}
	for key, value := range a {
		if b[key] != value {
			return false
		}
	}
	return true
}

func copyObjectWaitForWorkRequest(ctx context.Context, wID *string, entityType string, timeout time.Duration,
	client *objectstorage.ObjectStorageClient) error {

	stateConf := &StateChangeConf{
		Pending: []string{
			string(objectstorage.WorkRequestStatusAccepted),
			string(objectstorage.WorkRequestStatusInProgress),
			string(objectstorage.WorkRequestStatusCanceling),
		},
		Target: []string{
			string(objectstorage.WorkRequestSummaryStatusCompleted),
			string(objectstorage.WorkRequestSummaryStatusCanceled),
			string(objectstorage.WorkRequestStatusFailed),
		},
		Refresh: func() (any, string, error) {
			getWorkRequestRequest := objectstorage.GetWorkRequestRequest{}
			getWorkRequestRequest.WorkRequestId = wID
			workRequestResponse, err := client.GetWorkRequest(context.Background(), getWorkRequestRequest)
			wr := &workRequestResponse.WorkRequest
			return workRequestResponse, string(wr.Status), err
		},
		Timeout: timeout,
	}

	wrr, e := stateConf.WaitForStateContext(ctx, entityType)
	if e != nil {
		return fmt.Errorf("work request did not succeed, workId: %s, entity: %s. Message: %s", *wID, entityType, e)
	}

	wr := wrr.(objectstorage.GetWorkRequestResponse).WorkRequest
	if wr.Status == objectstorage.WorkRequestStatusFailed {
		errorMessage, _ := getObjectStorageErrorFromWorkRequest(ctx, wID, client)
		return fmt.Errorf("work request did not succeed, workId: %s, entity: %s. Message: %s", *wID, entityType, errorMessage)
	}

	return nil
}

func getObjectStorageErrorFromWorkRequest(ctx context.Context, workRequestID *string, client *objectstorage.ObjectStorageClient) (string, error) {
	req := objectstorage.ListWorkRequestErrorsRequest{}
	req.WorkRequestId = workRequestID
	res, err := client.ListWorkRequestErrors(ctx, req)

	if err != nil {
		return "", err
	}

	allErrs := make([]string, 0)
	for _, errs := range res.Items {
		allErrs = append(allErrs, *errs.Message)
	}

	errorMessage := strings.Join(allErrs, "\n")
	return errorMessage, nil
}
