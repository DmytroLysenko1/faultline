package main

import (
	"cmp"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/DmytroLysenko1/faultline/hack/internal/placementmap"
)

const (
	concernTimer          placementmap.Concern = "timer"
	concernRetry          placementmap.Concern = "retry"
	concernSpawn          placementmap.Concern = "spawn"
	concernClassification placementmap.Concern = "classification"
	concernExit           placementmap.Concern = "os-exit"
	concernEnvRead        placementmap.Concern = "env-read"
	concernRule           placementmap.Concern = "rule"
	concernHarness        placementmap.Concern = "harness"
	concernWiring         placementmap.Concern = "wiring"
	concernSignal         placementmap.Concern = "signal"
	concernExitMap        placementmap.Concern = "exit-map"
	concernCli            placementmap.Concern = "cli"
	concernRender         placementmap.Concern = "render"
	concernBudget         placementmap.Concern = "budget"
	concernExitCode       placementmap.Concern = "exit-code"
	concernOrchestration  placementmap.Concern = "orchestration"
	concernReadiness      placementmap.Concern = "readiness"
	concernHint           placementmap.Concern = "hint"
	concernExitEvent      placementmap.Concern = "exit-event"
	concernBounds         placementmap.Concern = "bounds"
	concernRestoreOrder   placementmap.Concern = "restore-order"
	concernStopOrder      placementmap.Concern = "stop-order"
	concernGrammar        placementmap.Concern = "grammar"
	concernSizing         placementmap.Concern = "sizing"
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
	findingListMark = ","
	pathSlash       = "/"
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
	return key + placementmap.ValueMark + value
}

type ownership string

const (
	ownedByJudgement        ownership = "judgement"
	ownedByJudgementOrValue ownership = "judgement-or-value"
	ownedOutsideCmd         ownership = "outside-cmd"
)

func allowedConcerns() map[placementmap.Layer][]placementmap.Concern {
	return map[placementmap.Layer][]placementmap.Concern{
		placementmap.LayerCmd:    {concernEnvRead, concernWiring, concernExit, concernSignal, concernExitMap},
		placementmap.LayerDomain: {concernRule, concernExitCode},
		placementmap.LayerApplication: {
			concernRule, concernOrchestration, concernBudget, concernExitCode, concernRetry,
			concernReadiness, concernClassification, concernTimer, concernSpawn,
		},
		placementmap.LayerInfrastructure: {
			concernRule, concernBudget, concernRetry, concernTimer, concernClassification,
			concernHint, concernExitCode, concernSpawn, concernRender,
		},
		placementmap.LayerInterfaces: {
			concernRule, concernCli, concernRender, concernBudget,
			concernClassification, concernExitCode, concernTimer, concernSpawn,
		},
		placementmap.LayerCli: {
			concernRule, concernCli, concernRender, concernClassification, concernExitCode, concernTimer, concernSpawn,
		},
		placementmap.LayerShared: {concernRule, concernTimer, concernRender, concernClassification, concernSpawn},
		placementmap.LayerHarness: {
			concernHarness, concernTimer, concernSpawn, concernClassification,
			concernRetry, concernEnvRead, concernExit,
		},
		placementmap.LayerTool: {
			concernCli, concernEnvRead, concernExit, concernRender,
			concernTimer, concernClassification, concernSpawn, concernRetry,
		},
	}
}

func concernOwnership() map[placementmap.Concern]ownership {
	return map[placementmap.Concern]ownership{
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

func judgementConcerns() []placementmap.Concern {
	var judged []placementmap.Concern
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

func ownedElsewhere(dir string, kind placementmap.Concern) bool {
	return placementmap.LayerOf(dir) == placementmap.LayerCmd && concernOwnership()[kind] == ownedOutsideCmd
}

func rowFindings(packages map[string]*packageInfo, rows map[string]*placementmap.Row, mapName string) []string {
	var lines []string
	for dir := range packages {
		if _, ok := rows[dir]; !ok {
			lines = append(lines, missingRow(dir, mapName))
		}
	}
	for dir, mapped := range rows {
		lines = append(lines, rowProblems(mapped, packages[dir])...)
	}
	return lines
}

func missingRow(dir, mapName string) string {
	return finding(kindMissingRow, dir, pair(placementmap.LayerKey, string(placementmap.LayerOf(dir))), pair(rowInKey, mapName))
}

func rowProblems(r *placementmap.Row, scanned *packageInfo) []string {
	if scanned == nil {
		return []string{finding(kindStaleRow, r.Dir)}
	}
	var lines []string
	if derived := placementmap.LayerOf(r.Dir); derived != r.Layer {
		lines = append(lines, finding(kindLayerMismatch, r.Dir, pair("map", string(r.Layer)), pair("path", string(derived))))
	}
	allowed := allowedConcerns()[r.Layer]
	for _, each := range scanned.held(r.Concerns) {
		if !slices.Contains(allowed, each) {
			lines = append(lines, finding(kindConcernNotAllowed, r.Dir, string(each), onLayer, string(r.Layer)))
		}
	}
	return lines
}

func (p *packageInfo) held(declared []placementmap.Concern) []placementmap.Concern {
	held := slices.Clone(declared)
	for derived := range p.derived {
		if !ownedElsewhere(p.dir, derived) && !slices.Contains(held, derived) {
			held = append(held, derived)
		}
	}
	slices.Sort(held)
	return held
}

func concernFindings(packages map[string]*packageInfo, mapped *placementmap.Map) []string {
	lines := make([]string, 0, len(packages))
	for dir, info := range packages {
		lines = append(lines, info.undeclared(mapped.Declared(dir))...)
	}
	owners := map[placementmap.Concern][]placementmap.ConcernRow{}
	for _, each := range mapped.Concerns {
		owners[each.Concern] = append(owners[each.Concern], each)
	}
	return slices.Concat(lines, ownerCountFindings(owners), unknownConcernFindings(owners))
}

func (p *packageInfo) undeclared(declared []placementmap.Concern) []string {
	var lines []string
	for each, place := range p.derived {
		if !ownedElsewhere(p.dir, each) && !slices.Contains(declared, each) {
			lines = append(lines, finding(kindConcernUndeclared, p.dir, string(each))+locationMark+place)
		}
	}
	return lines
}

func ownerCountFindings(owners map[placementmap.Concern][]placementmap.ConcernRow) []string {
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

func unknownConcernFindings(owners map[placementmap.Concern][]placementmap.ConcernRow) []string {
	var lines []string
	for each, rows := range owners {
		if !slices.Contains(judgementConcerns(), each) {
			lines = append(lines, finding(kindRowUnknown, string(each))+concernPlace(rows[0]))
		}
	}
	return lines
}

func ownerNames(rows []placementmap.ConcernRow) string {
	names := make([]string, 0, len(rows))
	for _, each := range rows {
		names = append(names, each.Owner)
	}
	return strings.Join(names, findingListMark)
}

func concernPlace(c placementmap.ConcernRow) string {
	return locationMark + lineWord + strconv.Itoa(c.Line)
}

func concernRowFindings(mapped *placementmap.Map) []string {
	var lines []string
	for _, each := range mapped.Concerns {
		lines = slices.Concat(lines, ownerProblems(each, mapped.Rows), fieldProblems(each))
	}
	return lines
}

func ownerProblems(c placementmap.ConcernRow, rows map[string]*placementmap.Row) []string {
	var lines []string
	if c.Owner == ownerPending {
		lines = append(lines, finding(kindOwnerPending, string(c.Concern))+concernPlace(c))
	}
	if valueOwnerMisused(c) {
		lines = append(lines, finding(kindValueOwnerNotAllowed, string(c.Concern))+concernPlace(c))
	}
	if ownerUnmapped(c, rows) {
		lines = append(lines, finding(kindOwnerNotMapped, string(c.Concern), c.Owner)+concernPlace(c))
	}
	return lines
}

func valueOwnerMisused(c placementmap.ConcernRow) bool {
	return c.Owner == ownerValue && concernOwnership()[c.Concern] != ownedByJudgementOrValue
}

func ownerUnmapped(c placementmap.ConcernRow, rows map[string]*placementmap.Row) bool {
	named := c.Owner != ownerPending && c.Owner != ownerValue
	return named && !mappedNonCmd(rows, c.Owner)
}

func mappedNonCmd(rows map[string]*placementmap.Row, dir string) bool {
	owner, mapped := rows[dir]
	return mapped && owner.Layer != placementmap.LayerCmd
}

func fieldProblems(c placementmap.ConcernRow) []string {
	var lines []string
	if c.Check != checkJudgement {
		lines = append(lines, finding(kindCheckNotJudgement, string(c.Concern), c.Check)+concernPlace(c))
	}
	if !slices.Contains(knownReviewers(), c.Reviewer) {
		lines = append(lines, finding(kindReviewerUnknown, string(c.Concern), c.Reviewer)+concernPlace(c))
	}
	return lines
}

func sizeFindings(packages map[string]*packageInfo, rows map[string]*placementmap.Row) []string {
	var lines []string
	for dir, info := range packages {
		lines = slices.Concat(lines, info.sizeProblems(cmp.Or(rows[dir], &placementmap.Row{})), info.fileProblems())
	}
	return lines
}

func (p *packageInfo) sizeProblems(mapped *placementmap.Row) []string {
	lines := strconv.Itoa(p.lines)
	if mapped.Split == "" && p.lines > packageLineWarn {
		return []string{finding(kindPackageOverLimit, p.dir, lines, noSplitPlan)}
	}
	if mapped.Split != "" && p.lines > mapped.MaxLines {
		measured := lines + linesWord + findingListMark
		return []string{finding(kindSplitRatchet, p.dir, measured, mapMax+strconv.Itoa(mapped.MaxLines))}
	}
	return nil
}

func (p *packageInfo) fileProblems() []string {
	if placementmap.LayerOf(p.dir) == placementmap.LayerHarness {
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

func pendingConcernRow(each placementmap.Concern) string {
	fields := []string{
		pair(placementmap.ConcernKey, string(each)),
		pair(placementmap.OwnerKey, ownerPending),
		pair(placementmap.CheckKey, checkJudgement),
		pair(placementmap.ReviewerKey, defaultReviewer),
	}
	return strings.Join(fields, kindSeparator)
}

func (p *packageInfo) mapRow() string {
	kind := placementmap.LayerOf(p.dir)
	names := make([]string, 0, len(p.derived))
	for _, each := range p.mapConcerns(kind) {
		names = append(names, string(each))
	}
	fields := []string{
		p.dir,
		pair(placementmap.LayerKey, string(kind)),
		pair(placementmap.ConcernsKey, strings.Join(names, placementmap.ListSeparator)),
	}
	if p.lines > packageLineWarn {
		fields = append(fields, pair(placementmap.SplitKey, pendingSplit), pair(placementmap.MaxKey, strconv.Itoa(p.lines)))
	}
	return strings.Join(fields, kindSeparator)
}

func (p *packageInfo) mapConcerns(kind placementmap.Layer) []placementmap.Concern {
	return p.held(defaultConcerns(kind))
}

func defaultConcerns(kind placementmap.Layer) []placementmap.Concern {
	defaults := map[placementmap.Layer][]placementmap.Concern{
		placementmap.LayerHarness: {concernHarness},
		placementmap.LayerCmd:     allowedConcerns()[placementmap.LayerCmd],
		placementmap.LayerTool:    {concernCli, concernEnvRead, concernExit},
	}
	if concerns, ok := defaults[kind]; ok {
		return concerns
	}
	return []placementmap.Concern{concernRule}
}
