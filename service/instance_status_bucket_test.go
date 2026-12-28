package service

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/types/constants"
)

func TestInstanceStatusScope(t *testing.T) {
	cases := []struct {
		bucket       string
		wantStatuses []string
		wantCodes    []string
		wantExcludes []string
	}{
		{"active", []string{"active"}, nil, nil},
		{"completed", []string{"completed"}, nil, nil},
		{"suspended", []string{"suspended"}, nil, nil},
		{"draft", []string{"draft"}, nil, nil},
		{"rejected", []string{"terminated"}, []string{constants.EndReasonCodeRejected}, nil},
		{"withdrawn", []string{"terminated"}, []string{constants.EndReasonCodeWithdrawn}, nil},
		{"terminated", []string{"terminated"}, nil, []string{constants.EndReasonCodeRejected, constants.EndReasonCodeWithdrawn}},
		{"", nil, nil, nil},
	}
	for _, tc := range cases {
		statuses, codes, excludes := instanceStatusScope(tc.bucket)
		require.Equal(t, tc.wantStatuses, statuses, "bucket=%q statuses", tc.bucket)
		require.Equal(t, tc.wantCodes, codes, "bucket=%q codes", tc.bucket)
		require.Equal(t, tc.wantExcludes, excludes, "bucket=%q excludes", tc.bucket)
	}
}

func TestInstanceStatusBucketsUseCodes(t *testing.T) {
	buckets := instanceStatusBuckets(true)
	require.Len(t, buckets, 7)
	byName := map[string]dao.InstanceStatusBucket{}
	for _, b := range buckets {
		byName[b.Name] = b
	}
	require.Equal(t, []string{constants.EndReasonCodeRejected}, byName["rejected"].EndReasonCodes)
	require.Empty(t, byName["rejected"].EndReasonPrefix)
	require.Equal(t, []string{constants.EndReasonCodeWithdrawn}, byName["withdrawn"].EndReasonCodes)
	require.Equal(t, []string{constants.EndReasonCodeRejected, constants.EndReasonCodeWithdrawn}, byName["terminated"].EndReasonExcludeCodes)
	require.Nil(t, byName["active"].EndReasonCodes)
	require.Nil(t, byName["active"].EndReasonExcludeCodes)
}

func TestLegacyEndReasonPrefixFilter(t *testing.T) {
	prefix, notPrefixes := legacyEndReasonPrefixFilter([]string{constants.EndReasonCodeRejected}, []string{constants.EndReasonCodeRejected, constants.EndReasonCodeWithdrawn})
	require.Equal(t, constants.EndReasonPrefixRejected, prefix)
	require.Equal(t, []string{constants.EndReasonPrefixRejected, constants.EndReasonPrefixWithdrawn}, notPrefixes)
}

// fakeInstanceStore 只为能力探测/桶翻译服务，不触达任何存储方法。
type fakeInstanceStore struct {
	InstanceStore
	declaresCodes bool
}

func (f *fakeInstanceStore) SupportsEndReasonCodes() bool { return f.declaresCodes }

// 未声明 SupportsEndReasonCodes 的旧替换存储（探测必须按不支持处理）。
type legacyInstanceStore struct {
	InstanceStore
}

func TestStoreSupportsEndReasonCodes(t *testing.T) {
	require.True(t, storeSupportsEndReasonCodes(&fakeInstanceStore{declaresCodes: true}))
	require.False(t, storeSupportsEndReasonCodes(&fakeInstanceStore{declaresCodes: false}))
	require.False(t, storeSupportsEndReasonCodes(&legacyInstanceStore{}), "未声明能力接口的旧存储按不支持处理")
}

func TestEndReasonAwareBucketsFallback(t *testing.T) {
	buckets := instanceStatusBuckets(false)

	// 声明支持：桶原样透传（机器码字段保留）
	got := endReasonAwareBuckets(&fakeInstanceStore{declaresCodes: true}, buckets)
	require.Equal(t, buckets, got)

	// 未声明：机器码翻译回旧前缀并清空，其余桶不动
	got = endReasonAwareBuckets(&legacyInstanceStore{}, buckets)
	byName := map[string]dao.InstanceStatusBucket{}
	for _, b := range got {
		byName[b.Name] = b
	}
	require.Nil(t, byName["active"].EndReasonCodes)
	require.Empty(t, byName["active"].EndReasonPrefix)
	require.Equal(t, constants.EndReasonPrefixRejected, byName["rejected"].EndReasonPrefix)
	require.Nil(t, byName["rejected"].EndReasonCodes)
	require.Equal(t, constants.EndReasonPrefixWithdrawn, byName["withdrawn"].EndReasonPrefix)
	require.Nil(t, byName["withdrawn"].EndReasonExcludeCodes)
	require.Equal(t, []string{constants.EndReasonPrefixRejected, constants.EndReasonPrefixWithdrawn}, byName["terminated"].EndReasonNotPrefixes)
	require.Nil(t, byName["terminated"].EndReasonExcludeCodes)
	// 非 end_reason 维度（状态集合）保持不变
	require.Equal(t, buckets[0].Statuses, got[0].Statuses)
}
