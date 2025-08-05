package consensus

import (
	"context"
	"fmt"
	"time"

	clientv3 "go.etcd.io/etcd/clientv3"
	"go.etcd.io/etcd/clientv3/concurrency"
)

type ETCDClient struct {
	client  *clientv3.Client
	session *concurrency.Session
}

func NewETCDClient(endpoints []string, dialTimeout time.Duration) (*ETCDClient, error) {
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: dialTimeout,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create etcd client: %w", err)
	}

	session, err := concurrency.NewSession(client, concurrency.WithTTL(10))
	if err != nil {
		client.Close()
		return nil, fmt.Errorf("failed to create etcd session: %w", err)
	}

	return &ETCDClient{
		client:  client,
		session: session,
	}, nil
}

func (e *ETCDClient) AcquireLock(ctx context.Context, key string) (*concurrency.Mutex, error) {
	mutex := concurrency.NewMutex(e.session, key)
	if err := mutex.Lock(ctx); err != nil {
		return nil, fmt.Errorf("failed to acquire lock: %w", err)
	}
	return mutex, nil
}

func (e *ETCDClient) ReleaseLock(ctx context.Context, mutex *concurrency.Mutex) error {
	return mutex.Unlock(ctx)
}

func (e *ETCDClient) Put(ctx context.Context, key, value string) error {
	_, err := e.client.Put(ctx, key, value)
	return err
}

func (e *ETCDClient) Get(ctx context.Context, key string) (string, error) {
	resp, err := e.client.Get(ctx, key)
	if err != nil {
		return "", err
	}
	
	if len(resp.Kvs) == 0 {
		return "", fmt.Errorf("key not found")
	}
	
	return string(resp.Kvs[0].Value), nil
}

func (e *ETCDClient) Delete(ctx context.Context, key string) error {
	_, err := e.client.Delete(ctx, key)
	return err
}

func (e *ETCDClient) Watch(ctx context.Context, key string) clientv3.WatchChan {
	return e.client.Watch(ctx, key)
}

func (e *ETCDClient) Close() error {
	if e.session != nil {
		e.session.Close()
	}
	return e.client.Close()
}

type LeaderElection struct {
	etcd     *ETCDClient
	election *concurrency.Election
	nodeID   string
}

func NewLeaderElection(etcd *ETCDClient, electionKey, nodeID string) *LeaderElection {
	election := concurrency.NewElection(etcd.session, electionKey)
	return &LeaderElection{
		etcd:     etcd,
		election: election,
		nodeID:   nodeID,
	}
}

func (le *LeaderElection) Campaign(ctx context.Context) error {
	return le.election.Campaign(ctx, le.nodeID)
}

func (le *LeaderElection) Resign(ctx context.Context) error {
	return le.election.Resign(ctx)
}

func (le *LeaderElection) IsLeader(ctx context.Context) (bool, error) {
	resp, err := le.election.Leader(ctx)
	if err != nil {
		return false, err
	}
	
	return string(resp.Kvs[0].Value) == le.nodeID, nil
}

func (le *LeaderElection) GetLeader(ctx context.Context) (string, error) {
	resp, err := le.election.Leader(ctx)
	if err != nil {
		return "", err
	}
	
	if len(resp.Kvs) == 0 {
		return "", fmt.Errorf("no leader found")
	}
	
	return string(resp.Kvs[0].Value), nil
}

func (le *LeaderElection) Observe(ctx context.Context) <-chan clientv3.GetResponse {
	return le.election.Observe(ctx)
}