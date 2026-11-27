// Copyright 2026 The NATS Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package server

import (
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// providerTestStore is a memory store that reports a registered storage type.
type providerTestStore struct {
	StreamStore
	storage StorageType
}

func (ps *providerTestStore) Type() StorageType { return ps.storage }

// registerTestStreamStoreProvider registers a provider of memory stores under
// storage and name, and unregisters it when the test ends. It counts the
// stores the provider made.
func registerTestStreamStoreProvider(t *testing.T, storage StorageType, name string) *atomic.Int32 {
	t.Helper()
	var made atomic.Int32
	err := RegisterStreamStoreProvider(storage, name, func(cfg StreamStoreConfig) (StreamStore, error) {
		mcfg := *cfg.StreamConfig
		mcfg.Storage = MemoryStorage
		ms, err := newMemStore(&mcfg)
		if err != nil {
			return nil, err
		}
		made.Add(1)
		return &providerTestStore{StreamStore: ms, storage: storage}, nil
	})
	require_NoError(t, err)
	t.Cleanup(func() {
		storageProviders.Lock()
		defer storageProviders.Unlock()
		delete(storageProviders.byName, storageProviders.byType[storage].name)
		delete(storageProviders.byType, storage)
	})
	return &made
}

func TestStreamStoreProviderRegister(t *testing.T) {
	const storage = StorageType(1000)
	registerTestStreamStoreProvider(t, storage, "TestProvider")

	provider := func(StreamStoreConfig) (StreamStore, error) { return nil, nil }
	for _, test := range []struct {
		name     string
		storage  StorageType
		provider StreamStoreProvider
	}{
		{"unset", 0, provider},
		{"file", FileStorage, provider},
		{"memory", MemoryStorage, provider},
		{"Other", 1001, nil},
		{"", 1001, provider},
		{"a b", 1001, provider},
		{`a"b`, 1001, provider},
		{"File", 1001, provider},
		{"MEMORY", 1001, provider},
		{"testprovider", 1001, provider},
		{"Other", storage, provider},
	} {
		t.Run(fmt.Sprintf("%d/%s", test.storage, test.name), func(t *testing.T) {
			if err := RegisterStreamStoreProvider(test.storage, test.name, test.provider); err == nil {
				t.Fatalf("RegisterStreamStoreProvider(%d, %q) succeeded", test.storage, test.name)
			}
		})
	}
}

func TestStreamStoreProviderStorageTypeJSON(t *testing.T) {
	const storage = StorageType(1000)
	registerTestStreamStoreProvider(t, storage, "TestProvider")

	require_Equal(t, storage.String(), "TestProvider")
	b, err := json.Marshal(storage)
	require_NoError(t, err)
	require_Equal(t, string(b), `"testprovider"`)

	for _, in := range []string{`"testprovider"`, `"TestProvider"`} {
		var st StorageType
		require_NoError(t, json.Unmarshal([]byte(in), &st))
		require_Equal(t, st, storage)
	}
	for _, in := range []string{`"other"`, `testprovider`, `"testprovider`, `""`} {
		var st StorageType
		if err := st.UnmarshalJSON([]byte(in)); err == nil {
			t.Fatalf("UnmarshalJSON(%s) = %v, want error", in, st)
		}
	}
	if _, err := StorageType(1001).MarshalJSON(); err == nil {
		t.Fatal("MarshalJSON of an unregistered storage type succeeded")
	}
}

func TestStreamStoreProviderStream(t *testing.T) {
	const storage = StorageType(1000)
	made := registerTestStreamStoreProvider(t, storage, "TestProvider")

	s := RunBasicJetStreamServer(t)
	defer s.Shutdown()
	nc, js := jsClientConnect(t, s)
	defer nc.Close()

	req := []byte(`{"name":"TEST","subjects":["foo"],"storage":"testprovider","max_bytes":1024}`)
	msg, err := nc.Request(fmt.Sprintf(JSApiStreamCreateT, "TEST"), req, time.Second)
	require_NoError(t, err)
	var resp JSApiStreamCreateResponse
	require_NoError(t, json.Unmarshal(msg.Data, &resp))
	if resp.Error != nil {
		t.Fatalf("stream create error: %v", resp.Error)
	}
	require_Equal(t, resp.Config.Storage, storage)
	require_Equal(t, made.Load(), 1)

	// A store of a registered provider counts as file storage.
	jsa := s.getJetStream()
	jsa.mu.RLock()
	memReserved, storeReserved := jsa.memReserved, jsa.storeReserved
	jsa.mu.RUnlock()
	require_Equal(t, memReserved, 0)
	require_Equal(t, storeReserved, 1024)

	_, err = js.Publish("foo", []byte("hello"))
	require_NoError(t, err)

	mset, err := s.GlobalAccount().lookupStream("TEST")
	require_NoError(t, err)
	if _, ok := mset.store.(*providerTestStore); !ok {
		t.Fatalf("stream store is %T, want the provider's store", mset.store)
	}
	require_Equal(t, mset.state().Msgs, 1)
}

func TestStreamStoreProviderClusteredStream(t *testing.T) {
	const storage = StorageType(1000)
	made := registerTestStreamStoreProvider(t, storage, "TestProvider")

	c := createJetStreamClusterExplicit(t, "R3S", 3)
	defer c.shutdown()
	nc, js := jsClientConnect(t, c.randomServer())
	defer nc.Close()

	req := []byte(`{"name":"TEST","subjects":["foo"],"storage":"testprovider","num_replicas":3}`)
	msg, err := nc.Request(fmt.Sprintf(JSApiStreamCreateT, "TEST"), req, 5*time.Second)
	require_NoError(t, err)
	var resp JSApiStreamCreateResponse
	require_NoError(t, json.Unmarshal(msg.Data, &resp))
	if resp.Error != nil {
		t.Fatalf("stream create error: %v", resp.Error)
	}
	c.waitOnStreamLeader(globalAccountName, "TEST")

	_, err = js.Publish("foo", []byte("hello"))
	require_NoError(t, err)

	// Each server makes a store for the stream and one for its Raft log.
	require_Equal(t, made.Load(), 6)
	checkFor(t, 2*time.Second, 100*time.Millisecond, func() error {
		for _, s := range c.servers {
			mset, err := s.GlobalAccount().lookupStream("TEST")
			if err != nil {
				return err
			}
			if msgs := mset.state().Msgs; msgs != 1 {
				return fmt.Errorf("%s has %d messages, want 1", s, msgs)
			}
		}
		return nil
	})
}

func TestStoreMsgSet(t *testing.T) {
	var sm StoreMsg
	sm.Set("foo", []byte("hdr"), []byte("msg"), 7, 42)
	require_Equal(t, sm.Subject(), "foo")
	require_Equal(t, string(sm.Header()), "hdr")
	require_Equal(t, string(sm.Message()), "msg")
	require_Equal(t, sm.Sequence(), 7)
	require_Equal(t, sm.TimeStamp(), 42)

	// Appending to the header must not overwrite the message.
	_ = append(sm.Header(), 'x')
	require_Equal(t, string(sm.Message()), "msg")

	sm.Set("bar", nil, []byte("m"), 8, 43)
	require_Equal(t, len(sm.Header()), 0)
	require_Equal(t, string(sm.Message()), "m")
}
