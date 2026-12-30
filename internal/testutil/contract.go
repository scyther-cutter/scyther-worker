package testutil

import (
	"bytes"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

func contractsDir() string {
	_, thisFile, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(thisFile), "..", "..", "contracts")
}

func ReadExample(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(contractsDir(), "examples", name))
	if err != nil {
		t.Fatalf("reading example %s: %v", name, err)
	}
	return b
}

func AssertMatchesSchema(t *testing.T, schema string, doc []byte) {
	t.Helper()
	c := jsonschema.NewCompiler()
	c.AssertFormat()
	sch, err := c.Compile(filepath.Join(contractsDir(), schema+".schema.json"))
	if err != nil {
		t.Fatalf("compiling schema %s: %v", schema, err)
	}
	inst, err := jsonschema.UnmarshalJSON(bytes.NewReader(doc))
	if err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if err := sch.Validate(inst); err != nil {
		t.Fatalf("message does not follow schema %s:\n%v\n%s", schema, err, doc)
	}
}
