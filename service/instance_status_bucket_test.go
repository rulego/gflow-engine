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
