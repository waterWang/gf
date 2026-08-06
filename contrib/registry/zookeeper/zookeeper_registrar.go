// Copyright GoFrame Author(https://goframe.org). All Rights Reserved.
//
// This Source Code Form is subject to the terms of the MIT License.
// If a copy of the MIT was not distributed with this file,
// You can obtain one at https://github.com/gogf/gf.

package zookeeper

import (
	"context"
	"path"
	"strings"
	"time"

	"github.com/go-zookeeper/zk"

	"github.com/gogf/gf/v2/errors/gerror"
	"github.com/gogf/gf/v2/net/gsvc"
)

// Register registers `service` to Registry.
// Note that it returns a new Service if it changes the input Service with custom one.
func (r *Registry) Register(_ context.Context, service gsvc.Service) (gsvc.Service, error) {
	var (
		data []byte
		err  error
	)
	if err = r.ensureName(r.opts.namespace, []byte(""), 0); err != nil {
		return service, gerror.Wrapf(
			err,
			"Error Creat node which name is %s",
			r.opts.namespace,
		)
	}
	prefix := strings.Trim(strings.ReplaceAll(service.GetPrefix(), "/", "-"), "-")
	servicePrefixPath := path.Join(r.opts.namespace, prefix)
	if err = r.ensureName(servicePrefixPath, []byte(""), 0); err != nil {
		return service, gerror.Wrapf(
			err,
			"Error Creat node which name is %s",
			servicePrefixPath,
		)
	}

	if data, err = marshal(&Content{
		Key:   service.GetKey(),
		Value: service.GetValue(),
	}); err != nil {
		return service, gerror.Wrapf(
			err,
			"Error with marshal Content to Json string",
		)
	}

	// Create a persistent parent node for the service name.
	// Each instance creates a sequential ephemeral child under this node,
	// allowing multiple instances of the same service to coexist.
	servicePath := path.Join(servicePrefixPath, service.GetName())
	if err = r.ensureName(servicePath, []byte(""), 0); err != nil {
		return service, gerror.Wrapf(
			err,
			"Error Creat node which name is %s",
			servicePath,
		)
	}

	// Create a sequential ephemeral child for this instance.
	// Using FlagSequence ensures each instance gets a unique path
	// (e.g., /namespace/prefix/ServiceName/instance-0000000001).
	// The ephemeral flag guarantees cleanup when the session disconnects.
	instancePath := servicePath + "/instance-"
	var createdPath string
	if len(r.opts.user) > 0 && len(r.opts.password) > 0 {
		createdPath, err = r.conn.Create(
			instancePath, data, zk.FlagEphemeral|zk.FlagSequence,
			zk.DigestACL(zk.PermAll, r.opts.user, r.opts.password),
		)
	} else {
		createdPath, err = r.conn.Create(
			instancePath, data, zk.FlagEphemeral|zk.FlagSequence,
			zk.WorldACL(zk.PermAll),
		)
	}
	if err != nil {
		return service, gerror.Wrapf(
			err,
			"Error with create instance node under %s",
			servicePath,
		)
	}

	// Track the instance path for graceful deregistration.
	r.instances.Store(service.GetKey(), createdPath)

	go r.reRegister(servicePath, service.GetKey(), data)
	return service, nil
}

// Deregister off-lines and removes `service` from the Registry.
func (r *Registry) Deregister(ctx context.Context, service gsvc.Service) error {
	v, ok := r.instances.Load(service.GetKey())
	if !ok {
		// Instance not found, nothing to deregister.
		return nil
	}
	r.instances.Delete(service.GetKey())
	instancePath := v.(string)

	ch := make(chan error, 1)
	go func() {
		err := r.conn.Delete(instancePath, -1)
		ch <- err
	}()
	var err error
	select {
	case <-ctx.Done():
		err = ctx.Err()
	case err = <-ch:
	}
	return gerror.Wrapf(err,
		"Error with deregister instance:%s",
		instancePath,
	)
}

// ensureName ensure node exists, if not exist, create and set data.
// Unlike the earlier version, it no longer removes ephemeral nodes that
// conflict — the caller should use sequential children for multi-instance
// support.
func (r *Registry) ensureName(path string, data []byte, flags int32) error {
	exists, _, err := r.conn.Exists(path)
	if err != nil {
		return gerror.Wrapf(err,
			"Error with check node exist which name is %s",
			path,
		)
	}
	if !exists {
		if len(r.opts.user) > 0 && len(r.opts.password) > 0 {
			_, err = r.conn.Create(path, data, flags, zk.DigestACL(zk.PermAll, r.opts.user, r.opts.password))
		} else {
			_, err = r.conn.Create(path, data, flags, zk.WorldACL(zk.PermAll))
		}
		if err != nil {
			return gerror.Wrapf(err,
				"Error with create node which name is %s",
				path,
			)
		}
	}
	return nil
}

// reRegister re-registers instance data when the ZK session is re-established.
// After a session change, the old ephemeral child is gone (ZooKeeper removes
// it automatically), so a new sequential child is created under the same
// service parent path.
func (r *Registry) reRegister(servicePath, serviceKey string, data []byte) {
	sessionID := r.conn.SessionID()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for range ticker.C {
		cur := r.conn.SessionID()
		// sessionID changed
		if cur > 0 && sessionID != cur {
			instancePath := servicePath + "/instance-"
			createdPath, err := r.conn.Create(
				instancePath, data, zk.FlagEphemeral|zk.FlagSequence,
				zk.WorldACL(zk.PermAll),
			)
			if err != nil {
				return
			}
			// Update the stored path for future deregistration.
			r.instances.Store(serviceKey, createdPath)
			sessionID = cur
		}
	}
}
