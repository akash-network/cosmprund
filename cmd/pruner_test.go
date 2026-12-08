package cmd

import (
	"fmt"
	"reflect"
	"testing"

	storetypes "cosmossdk.io/store/types"
	db "github.com/cosmos/cosmos-db"
)

func TestDiscoverStoreNames(t *testing.T) {
	mdb := db.NewMemDB()
	ci := storetypes.CommitInfo{
		Version: 42,
		StoreInfos: []storetypes.StoreInfo{
			{Name: "bank"}, {Name: "wasm"}, {Name: "acc"}, {Name: "hold"},
		},
	}
	bz, err := ci.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if err := mdb.Set([]byte(fmt.Sprintf("s/%d", 42)), bz); err != nil {
		t.Fatal(err)
	}

	got, err := discoverStoreNames(mdb, 42)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"acc", "bank", "hold", "wasm"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}

	if _, err := discoverStoreNames(mdb, 43); err == nil {
		t.Fatal("expected an error for a height without commit info")
	}
}

func TestDefaultStoreNamesIncludesV2Modules(t *testing.T) {
	have := map[string]bool{}
	for _, n := range defaultStoreNames() {
		have[n] = true
	}
	for _, n := range []string{"bank", "escrow", "wasm", "bme", "hold", "sink", "oracle", "epochs"} {
		if !have[n] {
			t.Errorf("default store list is missing %q", n)
		}
	}
}
