package metrics

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestReadyzWaitsForEveryGroupToKnowItsLeader(t *testing.T) {
	m := New("n1")
	h := m.Handler()
	code := func() int {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		return rec.Code
	}
	if code() != http.StatusServiceUnavailable {
		t.Fatal("a node that hasn't seen any group yet must not be ready")
	}
	m.setLeaderKnown(0, true)
	m.setLeaderKnown(1, false)
	if code() != http.StatusServiceUnavailable {
		t.Fatal("group 1 has no leader, node should not be ready")
	}
	m.setLeaderKnown(1, true)
	if code() != http.StatusOK {
		t.Fatal("every group has a leader, node should be ready")
	}
}
