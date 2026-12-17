package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// store[T] 管理一个 JSON 文件：启动时载入内存，更新在锁内改-写，.tmp + rename 原子替换。
// 载入时先以默认值打底再覆盖存量字段（settings 缺字段不丢默认）；
// 文件损坏时把原文件改名留档，绝不静默当空数据再覆盖回去。
type store[T any] struct {
	mu   sync.RWMutex
	path string
	data T
}

func newStore[T any](name string, def T) *store[T] {
	s := &store[T]{path: filepath.Join(cfg.DataDir, name), data: def}
	b, err := os.ReadFile(s.path)
	if err != nil {
		return s
	}
	v := def
	if err := json.Unmarshal(b, &v); err != nil {
		backup := fmt.Sprintf("%s.corrupt-%d", s.path, time.Now().Unix())
		if rerr := os.Rename(s.path, backup); rerr == nil {
			log.Printf("[store] %s 损坏(%v)，原文件留档 %s，使用默认值启动", name, err, backup)
		} else {
			log.Printf("[store] %s 损坏(%v)且留档失败(%v)，使用默认值启动", name, err, rerr)
		}
		return s
	}
	s.data = v
	return s
}

// get 返回深拷贝（经 JSON 往返），调用方在锁外读写不会与并发更新竞态。
func (s *store[T]) get() T {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, err := json.Marshal(s.data)
	if err != nil {
		return s.data
	}
	var v T
	if err := json.Unmarshal(b, &v); err != nil {
		return s.data
	}
	return v
}

func (s *store[T]) update(fn func(*T) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if fn != nil {
		if err := fn(&s.data); err != nil {
			return err
		}
	}
	return s.flushLocked()
}

// view 在锁内只读访问数据（回调内不得再调本 store 的 update/get，防死锁）。
func (s *store[T]) view(fn func(*T)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fn(&s.data)
}

// flush 带锁落盘（关机刷盘用，禁止绕锁直调 flushLocked）。
func (s *store[T]) flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.flushLocked()
}

func (s *store[T]) flushLocked() error {
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(s.data, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}

func writeJSONAtomic(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func readJSON(path string, v any) bool {
	b, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	return json.Unmarshal(b, v) == nil
}
