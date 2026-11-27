//go:build js && wasm

// Command brickdb-wasm compiles the BrickDB engine to WebAssembly. It opens
// an in-memory database (the browser has no file system; the full storage,
// WAL and recovery code still runs against an in-memory VFS) and exposes
//
//	brickdbExec(sql string) string   // JSON: {"results":[...], "error": "..."}
//
// to JavaScript. See web/index.html.
package main

import (
	"encoding/json"
	"syscall/js"

	"github.com/kishorep26/brickdb/engine"
)

type jsResult struct {
	Columns []string    `json:"columns,omitempty"`
	Rows    [][]*string `json:"rows,omitempty"`
	Tag     string      `json:"tag"`
}

type response struct {
	Results []jsResult `json:"results"`
	Error   string     `json:"error,omitempty"`
	InTxn   bool       `json:"inTransaction"`
}

func main() {
	db, err := engine.Open(":memory:", &engine.Options{PoolFrames: 2048})
	if err != nil {
		panic(err)
	}
	s := db.NewSession()
	js.Global().Set("brickdbExec", js.FuncOf(func(_ js.Value, args []js.Value) any {
		if len(args) != 1 {
			return `{"results":[],"error":"brickdbExec takes one SQL string"}`
		}
		res, err := s.Exec(args[0].String())
		out := response{Results: []jsResult{}, InTxn: s.InTransaction()}
		for _, r := range res {
			jr := jsResult{Columns: r.Columns, Tag: r.Tag}
			for _, row := range r.Rows {
				cells := make([]*string, len(row))
				for i, v := range row {
					if !v.IsNull() {
						str := v.String()
						cells[i] = &str
					}
				}
				jr.Rows = append(jr.Rows, cells)
			}
			out.Results = append(out.Results, jr)
		}
		if err != nil {
			out.Error = err.Error()
		}
		b, _ := json.Marshal(out)
		return string(b)
	}))
	js.Global().Set("brickdbStats", js.FuncOf(func(js.Value, []js.Value) any { return db.Stats() }))
	select {} // keep the Go runtime alive for callbacks
}
