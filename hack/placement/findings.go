package main

import (
	"cmp"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

type concern string

const (
	concernTimer          concern = "timer"
	concernRetry          concern = "retry"
	concernSpawn          concern = "spawn"
	concernClassification concern = "classification"
	concernExit           concern = "os-exit"
	concernEnvRead        concern = "env-read"
	concernRule           concern = "rule"
	concernHarness        concern = "harness"
	concernWiring         concern = "wiring"
	concernSignal         concern = "signal"
	concernExitMap        concern = "exit-map"
	concernCli            concern = "cli"
	concernRender         concern = "render"
	concernBudget         concern = "budget"
	concernExitCode       concern = "exit-code"
	concernOrchestration  concern = "orchestration"
	concernReadiness      concern = "readiness"
	concernHint           concern = "hint"
	concernExitEvent      concern = "exit-event"
	concernBounds         concern = "bounds"
	concernRestoreOrder   concern = "restore-order"
	concernStopOrder      concern = "stop-order"
	concernGrammar        concern = "grammar"
	concernSizing         concern = "sizing"
)

type findingKind string

const (
	kindMissingRow           findingKind = "missing-row"
	kindStaleRow             findingKind = "stale-row"
	kindEnvUnlisted          findingKind = "env-unlisted"
	kindLayerMismatch        findingKind = "layer-mismatch"
	kindConcernNotAllowed    findingKind = "concern-not-allowed"
	kindConcernUndeclared    findingKind = "concern-undeclared"
	kindWithoutOwner         findingKind = "concern-without-owner"
	kindDuplicateOwner       findingKind = "concern-duplicate-owner"
	kindRowUnknown           findingKind = "concern-row-unknown"
	kindOwnerPending         findingKind = "concern-owner-pending"
	kindValueOwnerNotAllowed findingKind = "concern-value-owner-not-allowed"
	kindOwnerNotMapped       findingKind = "concern-owner-not-mapped-non-cmd"
	kindCheckNotJudgement    findingKind = "concern-check-not-judgement"
	kindReviewerUnknown      findingKind = "concern-reviewer-unknown"
	kindHarnessNotGuarded    findingKind = "harness-not-in-depguard"
	kindGuardNotHarness      findingKind = "depguard-harness-not-test-row"
	kindPackageOverLimit     findingKind = "package-over-limit"
	kindSplitRatchet         findingKind = "split-ratchet"
	kindFileOverLimit        findingKind = "file-over-limit"
	kindEnvName              findingKind = "env-name"
)

const (
	packageLineWarn = 2500
	fileLineLimit   = 700
	ownerPending    = "owner-pending"
	ownerValue      = "value-owner"
	checkJudgement  = "judgement"
	defaultReviewer = "clean-arch"
	pendingSplit    = "TBD"
	envOutsideMain  = "env-read outside " + mainFile
	envOutsideCmd   = "outside cmd"
	lineWord        = "line "
	linesWord       = " lines"
	onLayer         = "on layer"
	mapMax          = "map max="
	noSplitPlan     = "lines, no split-plan"
	rowsWord        = "rows"
)

func warningKinds() []findingKind {
	return []findingKind{
		kindStaleRow,
		kindMissingRow,
		kindConcernUndeclared,
		kindHarnessNotGuarded,
		kindSplitRatchet,
	}
}

func finding(kind findingKind, parts ...string) string {
	return strings.Join(append([]string{string(kind)}, parts...), kindSeparator)
}

func pair(key, value string) string {
	return key + valueMark + value
}

type ownership string

const (
	ownedByJudgement        ownership = "judgement"
	ownedByJudgementOrValue ownership = "judgement-or-value"
	ownedOutsideCmd         ownership = "outside-cmd"
)

func allowedConcerns() map[layer][]concern {
	return map[layer][]concern{
		layerCmd:    {concernEnvRead, concernWiring, concernExit, concernSignal, concernExitMap},
		layerDomain: {concernRule, concernExitCode},
		layerApplication: {
			concernRule, concernOrchestration, concernBudget, concernExitCode, concernRetry,
			concernReadiness, concernClassification, concernTimer, concernSpawn,
		},
		layerInfrastructure: {
			concernRule, concernBudget, concernRetry, concernTimer, concernClassification,
			concernHint, concernExitCode, concernSpawn, concernRender,
		},
		layerInterfaces: {
			concernRule, concernCli, concernRender, concernBudget,
			concernClassification, concernExitCode, concernTimer, concernSpawn,
		},
		layerCli: {
			concernRule, concernCli, concernRender, concernClassification, concernExitCode, concernTimer, concernSpawn,
		},
		layerShared: {concernRule, concernTimer, concernRender, concernClassification, concernSpawn},
		layerHarness: {
			concernHarness, concernTimer, concernSpawn, concernClassification,
			concernRetry, concernEnvRead, concernExit,
		},
		layerTool: {
			concernCli, concernEnvRead, concernExit, concernRender,
			concernTimer, concernClassification, concernSpawn, concernRetry,
		},
	}
}

func concernOwnership() map[concern]ownership {
	return map[concern]ownership{
		concernBudget:         ownedByJudgement,
		concernRender:         ownedByJudgementOrValue,
		concernExitEvent:      ownedByJudgement,
		concernHint:           ownedByJudgementOrValue,
		concernReadiness:      ownedByJudgement,
		concernBounds:         ownedByJudgementOrValue,
		concernRestoreOrder:   ownedByJudgement,
		concernStopOrder:      ownedByJudgement,
		concernGrammar:        ownedByJudgementOrValue,
		concernSizing:         ownedByJudgement,
		concernTimer:          ownedOutsideCmd,
		concernRetry:          ownedOutsideCmd,
		concernSpawn:          ownedOutsideCmd,
		concernClassification: ownedOutsideCmd,
	}
}

func judgementConcerns() []concern {
	var judged []concern
	for each, owned := range concernOwnership() {
		if owned != ownedOutsideCmd {
			judged = append(judged, each)
		}
	}
	slices.Sort(judged)
	return judged
}

func knownReviewers() []string {
	return []string{defaultReviewer, "concurrency", "pocock", "osmani", "pstack", "security"}
}

func envToken() *regexp.Regexp {
	return regexp.MustCompile(`[A-Za-z0-9_]+`)
}

func ownedElsewhere(dir string, kind concern) bool {
	return layerOf(dir) == layerCmd && concernOwnership()[kind] == ownedOutsideCmd
}

func rowFindings(packages map[string]*packageInfo, rows map[string]*row, mapName string) []string {
	var lines []string
	for dir := range packages {
		if _, ok := rows[dir]; !ok {
			lines = append(lines, finding(kindMissingRow, dir, pair(layerKey, string(layerOf(dir))), pair(rowInKey, mapName)))
		}
	}
	for dir, mapped := range rows {
		lines = append(lines, mapped.problems(packages[dir])...)
	}
	return lines
}

func (r *row) problems(scanned *packageInfo) []string {
	if scanned == nil {
		return []string{finding(kindStaleRow, r.dir)}
	}
	var lines []string
	if derived := layerOf(r.dir); derived != r.layer {
		lines = append(lines, finding(kindLayerMismatch, r.dir, pair("map", string(r.layer)), pair("path", string(derived))))
	}
	allowed := allowedConcerns()[r.layer]
	for _, each := range scanned.held(r.concerns) {
		if !slices.Contains(allowed, each) {
			lines = append(lines, finding(kindConcernNotAllowed, r.dir, string(each), onLayer, string(r.layer)))
		}
	}
	return lines
}

func (p *packageInfo) held(declared []concern) []concern {
	held := slices.Clone(declared)
	for derived := range p.derived {
		if !ownedElsewhere(p.dir, derived) && !slices.Contains(held, derived) {
			held = append(held, derived)
		}
	}
	slices.Sort(held)
	return held
}

func concernFindings(packages map[string]*packageInfo, mapped *placementMap) []string {
	lines := make([]string, 0, len(packages))
	for dir, info := range packages {
		lines = append(lines, info.undeclared(mapped.declared(dir))...)
	}
	owners := map[concern][]concernRow{}
	for _, each := range mapped.concerns {
		owners[each.concern] = append(owners[each.concern], each)
	}
	return slices.Concat(lines, ownerCountFindings(owners), unknownConcernFindings(owners))
}

func (p *packageInfo) undeclared(declared []concern) []string {
	var lines []string
	for each, place := range p.derived {
		if !ownedElsewhere(p.dir, each) && !slices.Contains(declared, each) {
			lines = append(lines, finding(kindConcernUndeclared, p.dir, string(each))+locationMark+place)
		}
	}
	return lines
}

func ownerCountFindings(owners map[concern][]concernRow) []string {
	var lines []string
	for _, each := range judgementConcerns() {
		switch len(owners[each]) {
		case 0:
			lines = append(lines, finding(kindWithoutOwner, string(each)))
		case 1:
		default:
			lines = append(lines, finding(kindDuplicateOwner, string(each), rowsWord, ownerNames(owners[each])))
		}
	}
	return lines
}

func unknownConcernFindings(owners map[concern][]concernRow) []string {
	var lines []string
	for each, rows := range owners {
		if !slices.Contains(judgementConcerns(), each) {
			lines = append(lines, finding(kindRowUnknown, string(each))+rows[0].place())
		}
	}
	return lines
}

func ownerNames(rows []concernRow) string {
	names := make([]string, 0, len(rows))
	for _, each := range rows {
		names = append(names, each.owner)
	}
	return strings.Join(names, listSeparator)
}

func (c concernRow) place() string {
	return locationMark + lineWord + strconv.Itoa(c.line)
}

func concernRowFindings(mapped *placementMap) []string {
	var lines []string
	for _, each := range mapped.concerns {
		lines = slices.Concat(lines, each.ownerProblems(mapped.rows), each.fieldProblems())
	}
	return lines
}

func (c concernRow) ownerProblems(rows map[string]*row) []string {
	var lines []string
	if c.owner == ownerPending {
		lines = append(lines, finding(kindOwnerPending, string(c.concern))+c.place())
	}
	if c.valueOwnerMisused() {
		lines = append(lines, finding(kindValueOwnerNotAllowed, string(c.concern))+c.place())
	}
	if c.ownerUnmapped(rows) {
		lines = append(lines, finding(kindOwnerNotMapped, string(c.concern), c.owner)+c.place())
	}
	return lines
}

func (c concernRow) valueOwnerMisused() bool {
	return c.owner == ownerValue && concernOwnership()[c.concern] != ownedByJudgementOrValue
}

func (c concernRow) ownerUnmapped(rows map[string]*row) bool {
	named := c.owner != ownerPending && c.owner != ownerValue
	return named && !mappedNonCmd(rows, c.owner)
}

func mappedNonCmd(rows map[string]*row, dir string) bool {
	owner, mapped := rows[dir]
	return mapped && owner.layer != layerCmd
}

func (c concernRow) fieldProblems() []string {
	var lines []string
	if c.check != checkJudgement {
		lines = append(lines, finding(kindCheckNotJudgement, string(c.concern), c.check)+c.place())
	}
	if !slices.Contains(knownReviewers(), c.reviewer) {
		lines = append(lines, finding(kindReviewerUnknown, string(c.concern), c.reviewer)+c.place())
	}
	return lines
}

func sizeFindings(packages map[string]*packageInfo, rows map[string]*row) []string {
	var lines []string
	for dir, info := range packages {
		lines = slices.Concat(lines, info.sizeProblems(cmp.Or(rows[dir], &row{})), info.fileProblems())
	}
	return lines
}

func (p *packageInfo) sizeProblems(mapped *row) []string {
	lines := strconv.Itoa(p.lines)
	if mapped.split == "" && p.lines > packageLineWarn {
		return []string{finding(kindPackageOverLimit, p.dir, lines, noSplitPlan)}
	}
	if mapped.split != "" && p.lines > mapped.maxLines {
		return []string{finding(kindSplitRatchet, p.dir, lines+linesWord+listSeparator, mapMax+strconv.Itoa(mapped.maxLines))}
	}
	return nil
}

func (p *packageInfo) fileProblems() []string {
	if layerOf(p.dir) == layerHarness {
		return nil
	}
	var lines []string
	for file, count := range p.files {
		if count > fileLineLimit {
			lines = append(lines, finding(kindFileOverLimit, file, strconv.Itoa(count)+linesWord))
		}
	}
	return lines
}

func envFindings(envNames map[string]bool, literals []string) []string {
	var lines []string
	token := envToken()
	for _, literal := range literals {
		place, text, _ := strings.Cut(literal, literalMark)
		for _, word := range token.FindAllString(text, -1) {
			lines = append(lines, envNameFinding(envNames, word, place)...)
		}
	}
	return lines
}

func envNameFinding(envNames map[string]bool, word, place string) []string {
	if !envNames[word] {
		return nil
	}
	return []string{finding(kindEnvName, word, envOutsideCmd) + locationMark + place}
}

func generated(packages map[string]*packageInfo) []string {
	lines := make([]string, 0, len(packages))
	for _, info := range packages {
		lines = append(lines, info.mapRow())
	}
	slices.Sort(lines)
	for _, each := range judgementConcerns() {
		lines = append(lines, pendingConcernRow(each))
	}
	return lines
}

func pendingConcernRow(each concern) string {
	fields := []string{
		pair(concernKey, string(each)),
		pair(ownerKey, ownerPending),
		pair(checkKey, checkJudgement),
		pair(reviewerKey, defaultReviewer),
	}
	return strings.Join(fields, kindSeparator)
}

func (p *packageInfo) mapRow() string {
	kind := layerOf(p.dir)
	names := make([]string, 0, len(p.derived))
	for _, each := range p.mapConcerns(kind) {
		names = append(names, string(each))
	}
	fields := []string{
		p.dir,
		pair(layerKey, string(kind)),
		pair(concernsKey, strings.Join(names, listSeparator)),
	}
	if p.lines > packageLineWarn {
		fields = append(fields, pair(splitKey, pendingSplit), pair(maxKey, strconv.Itoa(p.lines)))
	}
	return strings.Join(fields, kindSeparator)
}

func (p *packageInfo) mapConcerns(kind layer) []concern {
	return p.held(defaultConcerns(kind))
}

func defaultConcerns(kind layer) []concern {
	defaults := map[layer][]concern{
		layerHarness: {concernHarness},
		layerCmd:     allowedConcerns()[layerCmd],
		layerTool:    {concernCli, concernEnvRead, concernExit},
	}
	if concerns, ok := defaults[kind]; ok {
		return concerns
	}
	return []concern{concernRule}
}
