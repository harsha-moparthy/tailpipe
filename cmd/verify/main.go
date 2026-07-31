// verify checks the pipeline's three central claims against ground truth,
// and exits non-zero when any of them fails — it is the CI gate, not a
// report generator that always smiles.
//
//	verify retention -truth t.jsonl -decisions d.jsonl
//	    every must-keep trace (error / high_cost / slow / flagged) present
//	    in the decision log AND kept; prints per-class retention and the
//	    overall trace/byte reduction.
//
//	verify reconcile -expect e.json -spend s.json
//	    per-tenant and per-(tenant,model) spans, tokens and picodollar cost
//	    from the collector equal the generator's source of truth EXACTLY.
//
//	verify leakscan -config c.json -store dir
//	    greps every storage segment for planted canaries; a canary from a
//	    hash/drop/truncate tenant on disk is a policy breach. Requires at
//	    least one raw-tenant canary as a positive control, so a broken
//	    scanner cannot pass silently.
package main

import (
	"bufio"
	"compress/gzip"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/harsha-moparthy/tailpipe/internal/accounting"
	"github.com/harsha-moparthy/tailpipe/internal/money"
	"github.com/harsha-moparthy/tailpipe/internal/payload"
	"github.com/harsha-moparthy/tailpipe/internal/pipeline"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: verify retention|reconcile|leakscan [flags]")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "retention":
		err = retention(os.Args[2:])
	case "reconcile":
		err = reconcile(os.Args[2:])
	case "leakscan":
		err = leakscan(os.Args[2:])
	default:
		err = fmt.Errorf("unknown subcommand %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "FAIL:", err)
		os.Exit(1)
	}
}

// TruthLine mirrors cmd/aigen's ground-truth record.
type TruthLine struct {
	TraceID  string `json:"traceId"`
	Tenant   string `json:"tenant"`
	Class    string `json:"class"`
	MustKeep bool   `json:"mustKeep"`
	Spans    int    `json:"spans"`
	CostPico int64  `json:"costPicodollars"`
}

func readJSONL[T any](path string, fn func(T)) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 64<<20)
	for sc.Scan() {
		if len(sc.Bytes()) == 0 {
			continue
		}
		var v T
		if err := json.Unmarshal(sc.Bytes(), &v); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		fn(v)
	}
	return sc.Err()
}

type decided struct {
	keep     bool
	salvaged bool
	bytes    int
}

func retention(args []string) error {
	fs := flag.NewFlagSet("retention", flag.ExitOnError)
	truthPath := fs.String("truth", "", "ground truth JSONL")
	decPath := fs.String("decisions", "", "decision log JSONL")
	fs.Parse(args)

	decs := make(map[string]*decided)
	var totalBytes, keptBytes int64
	err := readJSONL(*decPath, func(d pipeline.DecisionRecord) {
		e := decs[d.Trace]
		if e == nil {
			e = &decided{}
			decs[d.Trace] = e
		}
		if d.Keep {
			e.keep = true
		}
		if d.Salvaged {
			e.salvaged = true
		}
		e.bytes += d.Bytes
		totalBytes += int64(d.Bytes)
		if d.Keep {
			keptBytes += int64(d.Bytes)
		}
	})
	if err != nil {
		return err
	}

	type row struct{ total, kept, salvaged, missing int }
	classes := map[string]*row{}
	order := []string{"error", "high_cost", "slow", "flagged", "boring"}
	for _, c := range order {
		classes[c] = &row{}
	}
	violations := 0
	var totalTraces, keptTraces int
	err = readJSONL(*truthPath, func(t TruthLine) {
		r := classes[t.Class]
		if r == nil {
			r = &row{}
			classes[t.Class] = r
		}
		r.total++
		totalTraces++
		d := decs[t.TraceID]
		switch {
		case d == nil:
			r.missing++
			if t.MustKeep {
				violations++
			}
		case d.keep:
			r.kept++
			keptTraces++
			if d.salvaged {
				r.salvaged++
			}
		default:
			if t.MustKeep {
				violations++
			}
		}
	})
	if err != nil {
		return err
	}

	fmt.Println("## Retention by class")
	fmt.Println()
	fmt.Println("| class | traces | kept | retention | salvaged | undecided |")
	fmt.Println("|---|---:|---:|---:|---:|---:|")
	for _, c := range order {
		r := classes[c]
		if r.total == 0 {
			continue
		}
		fmt.Printf("| %s | %d | %d | %.4f%% | %d | %d |\n",
			c, r.total, r.kept, 100*float64(r.kept)/float64(r.total), r.salvaged, r.missing)
	}
	fmt.Println()
	fmt.Printf("Traces kept: %d / %d (%.2f%%) — trace reduction %.2f%%\n",
		keptTraces, totalTraces, 100*float64(keptTraces)/float64(totalTraces),
		100*(1-float64(keptTraces)/float64(totalTraces)))
	fmt.Printf("Wire bytes decided: %d, kept: %d — byte reduction %.2f%%\n",
		totalBytes, keptBytes, 100*(1-float64(keptBytes)/float64(totalBytes)))
	if violations > 0 {
		return fmt.Errorf("%d must-keep traces were dropped or undecided", violations)
	}
	fmt.Println()
	fmt.Println("PASS: 100% of must-keep traces retained")
	return nil
}

// spendFile mirrors accounting.Snapshot.
type spendFile = accounting.Snapshot

// expectFile mirrors cmd/aigen's Expect.
type expectFile struct {
	Cells []struct {
		Tenant       string `json:"tenant"`
		Model        string `json:"model"`
		Spans        int64  `json:"spans"`
		InputTokens  int64  `json:"input_tokens"`
		OutputTokens int64  `json:"output_tokens"`
		CostPico     int64  `json:"cost_picodollars"`
	} `json:"cells"`
	ByTenant map[string]struct {
		Spans        int64 `json:"spans"`
		InputTokens  int64 `json:"input_tokens"`
		OutputTokens int64 `json:"output_tokens"`
		CostPico     int64 `json:"cost_picodollars"`
	} `json:"by_tenant"`
	GenAISpans int64 `json:"genai_spans"`
}

func readJSONFile(path string, v any) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, v)
}

func reconcile(args []string) error {
	fs := flag.NewFlagSet("reconcile", flag.ExitOnError)
	expPath := fs.String("expect", "", "expected spend JSON (from aigen)")
	spendPath := fs.String("spend", "", "collector /api/spend JSON")
	fs.Parse(args)

	var exp expectFile
	if err := readJSONFile(*expPath, &exp); err != nil {
		return err
	}
	var got spendFile
	if err := readJSONFile(*spendPath, &got); err != nil {
		return err
	}

	gotCells := map[[2]string]accounting.Cell{}
	for _, c := range got.Cells {
		gotCells[[2]string{c.Tenant, c.Model}] = c
	}

	mismatches := 0
	fmt.Println("## Per-tenant reconciliation (expected == collector, exact)")
	fmt.Println()
	fmt.Println("| tenant | spans | input tok | output tok | cost (USD) | match |")
	fmt.Println("|---|---:|---:|---:|---:|:---:|")
	tenants := make([]string, 0, len(exp.ByTenant))
	for t := range exp.ByTenant {
		tenants = append(tenants, t)
	}
	sort.Strings(tenants)
	for _, t := range tenants {
		e := exp.ByTenant[t]
		g, ok := got.ByTenant[t]
		match := ok && g.Spans == e.Spans && g.InputTokens == e.InputTokens &&
			g.OutputTokens == e.OutputTokens && int64(g.CostPico) == e.CostPico
		mark := "exact"
		if !match {
			mark = "MISMATCH"
			mismatches++
		}
		fmt.Printf("| %s | %d | %d | %d | %s | %s |\n",
			t, e.Spans, e.InputTokens, e.OutputTokens, money.Pico(e.CostPico), mark)
	}
	// Tenants the collector saw but the generator did not would be phantom
	// spend — equally a reconciliation failure.
	for t := range got.ByTenant {
		if _, ok := exp.ByTenant[t]; !ok {
			fmt.Printf("| %s | — | — | — | — | PHANTOM |\n", t)
			mismatches++
		}
	}

	cellMismatch := 0
	for _, e := range exp.Cells {
		g, ok := gotCells[[2]string{e.Tenant, e.Model}]
		if !ok || g.Spans != e.Spans || g.InputTokens != e.InputTokens ||
			g.OutputTokens != e.OutputTokens || int64(g.CostPico) != e.CostPico {
			cellMismatch++
		}
	}
	extraCells := 0
	expCellKeys := map[[2]string]bool{}
	for _, e := range exp.Cells {
		expCellKeys[[2]string{e.Tenant, e.Model}] = true
	}
	for k := range gotCells {
		if !expCellKeys[k] {
			extraCells++
		}
	}

	fmt.Println()
	fmt.Printf("(tenant,model) cells: %d expected, %d exact, %d mismatched, %d phantom\n",
		len(exp.Cells), len(exp.Cells)-cellMismatch, cellMismatch, extraCells)
	fmt.Printf("GenAI spans: expected %d, collector accounted %d, duplicates absorbed %d\n",
		exp.GenAISpans, got.AccountedGen, got.DuplicateSpans)
	if got.AccountedGen != exp.GenAISpans {
		mismatches++
	}
	if mismatches+cellMismatch+extraCells > 0 {
		return fmt.Errorf("reconciliation failed: %d tenant, %d cell, %d phantom",
			mismatches, cellMismatch, extraCells)
	}
	fmt.Println()
	fmt.Println("PASS: spend reconciles exactly, to the picodollar")
	return nil
}

var canaryRe = regexp.MustCompile(`CANARY-([a-z0-9-]+?)-[0-9a-f]{8}`)

func leakscan(args []string) error {
	fs := flag.NewFlagSet("leakscan", flag.ExitOnError)
	cfgPath := fs.String("config", "", "collector config (payload policies)")
	storeDir := fs.String("store", "", "storage directory")
	fs.Parse(args)

	cfg, err := pipeline.LoadConfig(*cfgPath)
	if err != nil {
		return err
	}

	found := map[string]int{}
	scan := func(r io.Reader) error {
		sc := bufio.NewScanner(r)
		sc.Buffer(make([]byte, 1<<20), 64<<20)
		for sc.Scan() {
			for _, m := range canaryRe.FindAllStringSubmatch(sc.Text(), -1) {
				found[m[1]]++
			}
		}
		return sc.Err()
	}
	files, err := filepath.Glob(filepath.Join(*storeDir, "segment-*"))
	if err != nil {
		return err
	}
	if len(files) == 0 {
		return fmt.Errorf("no segments found in %s", *storeDir)
	}
	for _, path := range files {
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		var r io.Reader = f
		if strings.HasSuffix(path, ".gz") {
			zr, err := gzip.NewReader(f)
			if err != nil {
				f.Close()
				return err
			}
			r = zr
		}
		err = scan(r)
		f.Close()
		if err != nil {
			return err
		}
	}

	fmt.Println("## Payload leak scan (canaries on disk, by tenant)")
	fmt.Println()
	fmt.Println("| tenant | policy | canaries on disk | verdict |")
	fmt.Println("|---|---|---:|:---:|")
	tenants := make([]string, 0, len(found))
	for t := range found {
		tenants = append(tenants, t)
	}
	// Include protected tenants with zero findings so the table shows them.
	for t := range cfg.Payload.Tenants {
		if _, ok := found[t]; !ok {
			tenants = append(tenants, t)
		}
	}
	sort.Strings(tenants)
	violations, rawSeen := 0, 0
	for _, t := range tenants {
		pol := cfg.Payload.For(t)
		n := found[t]
		verdict := "ok"
		switch pol.Mode {
		case payload.Raw:
			if n > 0 {
				rawSeen++ // positive control: scanner demonstrably works
			}
		default:
			// truncate canaries are planted past the cut; hash/drop remove
			// the payload entirely. Any survivor is a policy breach.
			if n > 0 {
				verdict = "LEAK"
				violations++
			}
		}
		fmt.Printf("| %s | %s | %d | %s |\n", t, pol.Mode, n, verdict)
	}
	fmt.Println()
	if rawSeen == 0 {
		return fmt.Errorf("positive control failed: no raw-tenant canaries found — scanner or run is broken")
	}
	if violations > 0 {
		return fmt.Errorf("%d protected tenants leaked payload to disk", violations)
	}
	fmt.Println("PASS: zero canaries from protected tenants; raw positive control present")
	return nil
}
