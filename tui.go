package main

import (
	"fmt"
	"os"
	"strings"
	"time"
	"unicode/utf8"

	"charm.land/bubbles/v2/filepicker"
	"charm.land/bubbles/v2/progress"
	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
)

const (
	tuiTickInterval = 200 * time.Millisecond
	tuiVisibleRows  = 8
	// The picker lives in the dialog area of the dashboard, so it must not
	// claim the whole terminal the way filepicker's AutoHeight would.
	pickerRows = 8
)

type tuiMode int

const (
	modeNormal tuiMode = iota
	modeSeed
	modeFetch
	modeBlueprint
	modeSeedPicker
	modeBlueprintPicker
	modeConnect
	modeHelp
)

type tickMsg struct{}

type statusMsg struct {
	text string
	err  error
}

var (
	tuiTitle       = lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("86"))
	tuiMuted       = lipgloss.NewStyle().Foreground(lipgloss.Color("244"))
	tuiActive      = lipgloss.NewStyle().Foreground(lipgloss.Color("86")).Background(lipgloss.Color("236"))
	tuiBad         = lipgloss.NewStyle().Foreground(lipgloss.Color("196"))
	tuiGood        = lipgloss.NewStyle().Foreground(lipgloss.Color("42"))
	tuiBorder      = lipgloss.NewStyle().Foreground(lipgloss.Color("240"))
	tuiBorderFocus = lipgloss.NewStyle().Foreground(lipgloss.Color("86"))
)

// tuiModel is a thin view over appRuntime. It never mutates sessions directly;
// every action goes through the public FileShareApp API.
type tuiModel struct {
	rt     *appRuntime
	feed   *eventFeed
	logger *tuiLogger

	width, height int
	focus         int // 0 = sessions, 1 = discovered
	sessionIdx    int
	discoveryIdx  int
	mode          tuiMode
	input         textinput.Model
	picker        filepicker.Model
	status        string
	showLogs      bool

	sessions       []SessionView
	discovered     []ClusterView
	events         []Event
	logs           []string
	peers          int
	discoveryPeers int
}

func newTUIModel(rt *appRuntime, feed *eventFeed, logger *tuiLogger) tuiModel {
	input := textinput.New()
	input.CharLimit = 512
	input.SetWidth(60)
	input.Prompt = "> "

	m := tuiModel{
		rt:     rt,
		feed:   feed,
		logger: logger,
		input:  input,
		status: "ready",
	}
	m.refresh()
	return m
}

func (m tuiModel) Init() tea.Cmd {
	return tea.Batch(
		tea.RequestWindowSize,
		tea.Tick(tuiTickInterval, func(time.Time) tea.Msg { return tickMsg{} }),
	)
}

func (m tuiModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.width, m.height = msg.Width, msg.Height
		// The picker keeps its own bounded height (AutoHeight is off), but it
		// still needs the resize to recompute its visible index range.
		m.picker, _ = m.picker.Update(msg)

	case tickMsg:
		m.refresh()
		return m, tea.Tick(tuiTickInterval, func(time.Time) tea.Msg { return tickMsg{} })

	case statusMsg:
		if msg.err != nil {
			m.status = tuiBad.Render("error: " + msg.err.Error())
		} else {
			m.status = tuiGood.Render(msg.text)
		}
		return m, nil

	case tea.KeyPressMsg:
		if m.mode == modeHelp && msg.String() == "?" {
			m.mode = modeNormal
			return m, nil
		}
		if m.isPickerMode() {
			return m.updatePicker(msg)
		}
		if m.mode != modeNormal {
			switch msg.String() {
			case "esc":
				m.mode = modeNormal
				m.input.Blur()
				m.input.Reset()
				m.status = "cancelled"
				return m, nil
			case "enter":
				return m, m.confirm()
			}
			var cmd tea.Cmd
			m.input, cmd = m.input.Update(msg)
			if m.mode == modeFetch {
				m.status = m.hashHint(m.input.Value())
			}
			return m, cmd
		}

		switch msg.String() {
		case "q", "ctrl+c":
			return m, func() tea.Msg {
				m.rt.Shutdown()
				return tea.Quit()
			}
		case "enter":
			if m.focus != 1 {
				m.status = "switch to the discovered pane first (tab)"
				return m, nil
			}
			if m.discoveryIdx >= len(m.discovered) {
				m.status = "no discovered file selected"
				return m, nil
			}
			c := m.discovered[m.discoveryIdx]
			hash, name := c.InfoHash, c.FileName
			return m, func() tea.Msg {
				if err := m.rt.App.Fetch(hash); err != nil {
					return statusMsg{err: err}
				}
				return statusMsg{text: "requested " + name + " (" + shortHash(hash) + ")"}
			}
		case "?":
			m.mode = modeHelp
		case "a":
			return m, m.beginPicker(modeSeedPicker)
		case "f":
			prefill := ""
			if m.focus == 1 && m.discoveryIdx < len(m.discovered) {
				prefill = m.discovered[m.discoveryIdx].InfoHash
			}
			m.beginInput(modeFetch, "Info hash to fetch: ", prefill)
		case "b":
			return m, m.beginPicker(modeBlueprintPicker)
		case "c":
			m.beginInput(modeConnect, "Peer host:port: ", "")
		case "d":
			if m.focus != 0 {
				m.status = "switch to the sessions pane first (tab)"
				return m, nil
			}
			if m.sessionIdx >= len(m.sessions) {
				m.status = "no session selected"
				return m, nil
			}
			s := m.sessions[m.sessionIdx]
			hash, name := s.InfoHash, s.FileName
			return m, func() tea.Msg {
				if err := m.rt.App.RemoveSession(hash); err != nil {
					return statusMsg{err: err}
				}
				return statusMsg{text: "dropped " + name + " (" + shortHash(hash) + ")"}
			}
		case "l":
			m.showLogs = !m.showLogs
		case "tab":
			m.focus = 1 - m.focus
		case "up", "k":
			m.move(-1)
		case "down", "j":
			m.move(1)
		}
		return m, nil
	}

	// filepicker's asynchronous directory reads arrive as its own internal
	// message type. Without forwarding them the browser stays empty.
	if m.isPickerMode() {
		var cmd tea.Cmd
		m.picker, cmd = m.picker.Update(msg)
		return m, cmd
	}
	return m, nil
}

func (m tuiModel) isPickerMode() bool {
	return m.mode == modeSeedPicker || m.mode == modeBlueprintPicker
}

// beginPicker opens a browser for the requested action. Seeding accepts any
// file; blueprint loading only offers .json manifests and starts in storage.
func (m *tuiModel) beginPicker(mode tuiMode) tea.Cmd {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		home = "."
	}

	p := filepicker.New()
	p.CurrentDirectory = home
	p.AutoHeight = false // keep the browser inside the dashboard's dialog area
	p.SetHeight(pickerRows)
	p.ShowPermissions = false
	if mode == modeBlueprintPicker {
		start := m.rt.storagePath()
		if info, err := os.Stat(start); err != nil || !info.IsDir() {
			start = home
		}
		p.CurrentDirectory = start
		p.AllowedTypes = []string{".json"}
	}

	m.picker = p
	m.mode = mode
	m.status = "enter open/select · t type path · esc cancel"
	// Opening a browser must actually read the directory; without this the
	// freshly created picker renders "No Files Found".
	return m.picker.Init()
}

// updatePicker routes keys through the filepicker while reserving esc for
// "leave the browser" (the picker's own Back binding also includes esc, so it
// must never see that key) and t for the typed-path fallback.
func (m tuiModel) updatePicker(msg tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "esc":
		m.mode = modeNormal
		m.status = "cancelled"
		return m, nil
	case "t":
		if m.mode == modeSeedPicker {
			m.beginInput(modeSeed, "File path to seed: ", "")
		} else {
			m.beginInput(modeBlueprint, "Blueprint hash or path: ", "")
		}
		return m, nil
	}

	var cmd tea.Cmd
	m.picker, cmd = m.picker.Update(msg)
	if selected, path := m.picker.DidSelectFile(msg); selected {
		mode := m.mode
		m.mode = modeNormal
		m.status = "loading " + path
		if mode == modeSeedPicker {
			return m, m.seedAction(path)
		}
		return m, m.blueprintAction(path)
	}
	return m, cmd
}

// seedAction and blueprintAction are shared by the typed dialog and the
// browser so both paths run exactly the same app API.
func (m tuiModel) seedAction(path string) tea.Cmd {
	return func() tea.Msg {
		b, err := m.rt.App.AddSeed(path, m.rt.Opts.ChunkSize)
		if err != nil {
			return statusMsg{err: err}
		}
		return statusMsg{text: fmt.Sprintf("seeding %s (%s)", b.FileName, shortHash(b.InfoHash))}
	}
}

func (m tuiModel) blueprintAction(path string) tea.Cmd {
	return func() tea.Msg {
		if err := m.rt.App.FetchFromBlueprint(path); err != nil {
			return statusMsg{err: err}
		}
		return statusMsg{text: "loaded blueprint " + path}
	}
}

func (m *tuiModel) beginInput(mode tuiMode, prompt, prefill string) {
	m.mode = mode
	m.input.Prompt = prompt
	m.input.SetValue(prefill)
	m.input.CursorEnd()
	_ = m.input.Focus()
	m.status = "enter to confirm, esc to cancel"
	if mode == modeFetch {
		m.status = m.hashHint(prefill)
	}
}

// hashHint shows which full hash a typed value resolves to, so a 12-character
// prefix copied from the discovered list is never a mystery.
func (m *tuiModel) hashHint(value string) string {
	h, err := m.resolveHash(value)
	if err != nil || h == "" {
		return "enter to confirm, esc to cancel"
	}
	return "resolved: " + h + "  (enter to confirm)"
}

// resolveHash accepts a full 64-character hash or a unique prefix. The
// discovered pane only displays 12 characters, so copying what you see must
// still work.
func (m *tuiModel) resolveHash(value string) (string, error) {
	h := strings.ToLower(strings.TrimSpace(strings.Trim(value, "\"'")))
	if h == "" {
		return "", fmt.Errorf("select a discovered file, or paste the full 64-character hash")
	}
	if _, err := decodeInfoHash(h); err == nil {
		return h, nil
	}
	if !isHexPrefix(h) {
		return "", fmt.Errorf("info hash must be hexadecimal; select a discovered file or paste the full 64-character hash")
	}

	var matches []string
	seen := make(map[string]bool)
	add := func(candidate string) {
		candidate = strings.ToLower(candidate)
		if strings.HasPrefix(candidate, h) && !seen[candidate] {
			seen[candidate] = true
			matches = append(matches, candidate)
		}
	}
	for _, c := range m.discovered {
		add(c.InfoHash)
	}
	for _, s := range m.sessions {
		add(s.InfoHash)
	}

	switch len(matches) {
	case 0:
		return "", fmt.Errorf("no discovered file matches %q; select a row or paste the full 64-character hash", h)
	case 1:
		return matches[0], nil
	default:
		return "", fmt.Errorf("ambiguous hash %q: %d files match; paste more characters", h, len(matches))
	}
}

func (m *tuiModel) move(delta int) {
	if m.focus == 0 {
		m.sessionIdx = clampIndex(m.sessionIdx+delta, len(m.sessions))
	} else {
		m.discoveryIdx = clampIndex(m.discoveryIdx+delta, len(m.discovered))
	}
}

func clampIndex(idx, length int) int {
	if length == 0 {
		return 0
	}
	if idx < 0 {
		return 0
	}
	if idx >= length {
		return length - 1
	}
	return idx
}

func (m *tuiModel) confirm() tea.Cmd {
	value := strings.TrimSpace(m.input.Value())
	mode := m.mode
	m.mode = modeNormal
	m.input.Blur()
	m.input.Reset()

	if value == "" {
		m.status = "cancelled (empty input)"
		return nil
	}
	if mode == modeHelp {
		return nil
	}

	switch mode {
	case modeSeed:
		return m.seedAction(value)
	case modeBlueprint:
		return m.blueprintAction(value)
	}

	return func() tea.Msg {
		switch mode {
		case modeFetch:
			hash, err := m.resolveHash(value)
			if err != nil {
				return statusMsg{err: err}
			}
			if err := m.rt.App.Fetch(hash); err != nil {
				return statusMsg{err: err}
			}
			return statusMsg{text: "requested " + shortHash(hash) + " (" + hash + ")"}
		case modeConnect:
			if err := m.rt.App.swarm.Dial(value); err != nil {
				return statusMsg{err: err}
			}
			return statusMsg{text: "connected to " + value}
		}
		return nil
	}
}

func (m *tuiModel) refresh() {
	m.sessions = m.rt.App.Sessions()
	m.discovered = nil
	if m.rt.Discovery != nil {
		m.discovered = m.rt.Discovery.Clusters()
	}
	m.events = m.feed.Snapshot(tuiVisibleRows)
	m.logs = m.logger.Snapshot(tuiVisibleRows)
	m.peers = len(m.rt.App.swarm.Peers())
	uniquePeers := make(map[string]bool)
	for _, c := range m.discovered {
		for _, addr := range c.Peers {
			uniquePeers[addr] = true
		}
	}
	m.discoveryPeers = len(uniquePeers)
	m.sessionIdx = clampIndex(m.sessionIdx, len(m.sessions))
	m.discoveryIdx = clampIndex(m.discoveryIdx, len(m.discovered))
}

func (m tuiModel) View() tea.View {
	v := tea.NewView(m.render())
	v.AltScreen = true
	v.WindowTitle = "P2P File Share"
	return v
}

// render lays the dashboard out as separate rounded panels. Width comes from
// Bubble Tea's WindowSizeMsg; the fallback keeps unit tests and very small
// terminals readable.
func (m tuiModel) render() string {
	status := tuiMuted.Render("a browse | b blueprints | f hash | enter download | d drop | c connect") + "\n" +
		tuiMuted.Render("tab pane | l logs | ? help | q quit") + "\n" + m.status

	// Dialogs are modal: on a normal 24-row terminal the full dashboard plus a
	// browser would not fit, so show only the active dialog and the status bar.
	if title, body, ok := m.dialogBody(); ok {
		return strings.Join([]string{
			m.panel(title, body, true),
			m.panel("STATUS", status, false),
		}, "\n")
	}

	panels := []string{
		m.panel("P2P FILE SHARE", m.headerBody(), false),
		m.panel("SESSIONS", m.sessionsBody(), m.focus == 0),
		m.panel("DISCOVERED FILES", m.discoveredBody(), m.focus == 1),
		m.panel("EVENTS", m.eventsBody(), false),
	}
	if m.showLogs {
		panels = append(panels, m.panel("LOGS", m.logsBody(), false))
	}
	panels = append(panels, m.panel("STATUS", status, false))
	return strings.Join(panels, "\n")
}

func (m tuiModel) boxWidth() int {
	if m.width >= 24 {
		return m.width
	}
	return 80
}

// panel draws a rounded box with its title embedded in the top border.
func (m tuiModel) panel(title, body string, focused bool) string {
	w := m.boxWidth()
	contentW := w - 4 // │ + space on each side
	border := tuiBorder
	if focused {
		border = tuiBorderFocus
	}

	dashes := max(0, w-lipgloss.Width(title)-5) // ╭─ + title + space + ╮
	top := border.Render("╭─ " + tuiTitle.Render(title) + " " + strings.Repeat("─", dashes) + "╮")
	bottom := border.Render("╰" + strings.Repeat("─", w-2) + "╯")

	var b strings.Builder
	b.WriteString(top + "\n")
	for _, line := range strings.Split(strings.TrimRight(body, "\n"), "\n") {
		line = fitLine(line, contentW)
		pad := max(0, contentW-lipgloss.Width(line))
		b.WriteString(border.Render("│ ") + line + strings.Repeat(" ", pad) + border.Render(" │") + "\n")
	}
	b.WriteString(bottom)
	return b.String()
}

// fitLine trims an already-styled line to n display cells, preserving ANSI
// sequences so a truncated row cannot bleed its colour into the box padding.
func fitLine(s string, n int) string {
	if n <= 0 {
		return ""
	}
	if lipgloss.Width(s) <= n {
		return s
	}
	if n == 1 {
		return "…"
	}

	var b strings.Builder
	width := 0
	for i := 0; i < len(s); {
		if s[i] == 0x1b {
			end := strings.IndexByte(s[i:], 'm')
			if end < 0 {
				break
			}
			b.WriteString(s[i : i+end+1])
			i += end + 1
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if width+lipgloss.Width(string(r)) >= n {
			b.WriteString("…\x1b[0m")
			return b.String()
		}
		b.WriteString(string(r))
		width += lipgloss.Width(string(r))
		i += size
	}
	return b.String()
}

func (m tuiModel) headerBody() string {
	var b strings.Builder
	discovery := "off"
	if m.rt.Discovery != nil {
		discovery = fmt.Sprintf("on (%d files, %d peers)", len(m.discovered), m.discoveryPeers)
	} else if m.rt.DiscoveryErr != nil {
		discovery = "unavailable"
	}
	fmt.Fprintf(&b, "listen=%s  discovery=%s  peers=%d\n", m.rt.Opts.Listen, discovery, m.peers)

	node := "none"
	if m.rt.Discovery != nil {
		id := m.rt.Discovery.ID()
		if len(id) > 8 {
			id = id[:8]
		}
		node = id + "… (session)"
	}
	fmt.Fprintf(&b, "storage=%s  node=%s\n", m.rt.storagePath(), node)
	b.WriteString(tuiMuted.Render("discovery list is in memory (~9s)") + "\n")
	b.WriteString(tuiMuted.Render("blueprints and downloads live under storage") + "\n")
	if m.rt.DiscoveryErr != nil {
		b.WriteString(tuiBad.Render("discovery: "+m.rt.DiscoveryErr.Error()) + "\n")
		b.WriteString(tuiMuted.Render("hint: use --peer host:port --infohash <hash> (see 'l' logs)") + "\n")
	}
	return b.String()
}

func (m tuiModel) sessionsBody() string {
	var b strings.Builder
	if m.focus == 0 {
		b.WriteString(tuiMuted.Render("tab: discovered pane") + "\n")
	}
	if len(m.sessions) == 0 {
		b.WriteString(tuiMuted.Render("no sessions; press 'a' to browse a file to seed") + "\n")
	}
	for i, s := range m.sessions {
		line := fmt.Sprintf("%-18s %-11s %3d/%-3d %s", truncate(s.FileName, 18), s.Role, s.ChunksDone, s.ChunksTotal, bar(s))
		if i == m.sessionIdx {
			line = tuiActive.Render(line)
		}
		b.WriteString(line + "\n")
	}
	return b.String()
}

func (m tuiModel) discoveredBody() string {
	var b strings.Builder
	if m.focus == 1 {
		b.WriteString(tuiMuted.Render("enter: download · tab: sessions pane") + "\n")
	}
	if len(m.discovered) == 0 {
		switch {
		case !m.rt.Opts.UseDiscovery:
			b.WriteString(tuiMuted.Render("discovery disabled (--discovery=false)") + "\n")
			b.WriteString(tuiMuted.Render("add a peer with 'c', then fetch with 'f'") + "\n")
		case m.rt.DiscoveryErr != nil:
			b.WriteString(tuiMuted.Render("multicast unavailable (see 'l' logs)") + "\n")
			b.WriteString(tuiMuted.Render("add a peer with 'c', then fetch with 'f'") + "\n")
		default:
			b.WriteString(tuiMuted.Render("nothing announced yet") + "\n")
		}
	}
	for i, c := range m.discovered {
		line := fmt.Sprintf("%s  %-18s %d peers", shortHash(c.InfoHash), truncate(c.FileName, 18), len(c.Peers))
		if i == m.discoveryIdx {
			line = tuiActive.Render(line)
		}
		b.WriteString(line + "\n")
	}
	return b.String()
}

func (m tuiModel) eventsBody() string {
	var b strings.Builder
	if len(m.events) == 0 {
		b.WriteString(tuiMuted.Render("waiting for activity...") + "\n")
	}
	for _, e := range m.events {
		b.WriteString(formatEvent(e) + "\n")
	}
	return b.String()
}

func (m tuiModel) logsBody() string {
	var b strings.Builder
	for _, line := range m.logs {
		b.WriteString(truncate(line, 120) + "\n")
	}
	return b.String()
}

// dialogBody returns the title and contents of the transient bottom panel.
func (m tuiModel) dialogBody() (string, string, bool) {
	switch {
	case m.mode == modeHelp:
		return "KEYS", strings.Join([]string{
			"a browse files to seed   b browse blueprints (.json)",
			"t type a path in a browser   f fetch hash   enter download selected",
			"d drop session   c connect peer   up/down move   tab switch pane",
			"l logs   ? close help   q quit",
		}, "\n"), true
	case m.isPickerMode():
		label := "SELECT FILE TO SEED"
		if m.mode == modeBlueprintPicker {
			label = "SELECT BLUEPRINT (.json)"
		}
		body := tuiMuted.Render("dir="+m.picker.CurrentDirectory) + "\n" +
			strings.TrimRight(m.picker.View(), "\n") + "\n" +
			tuiMuted.Render("↑/↓ move · ←/backspace back · enter open/select · t type path · esc cancel")
		return label, body, true
	case m.mode != modeNormal:
		return "INPUT", m.input.View(), true
	}
	return "", "", false
}

func bar(s SessionView) string {
	p := progress.New(progress.WithWidth(16), progress.WithoutPercentage())
	if s.ChunksTotal == 0 {
		return p.ViewAs(0)
	}
	return p.ViewAs(float64(s.ChunksDone) / float64(s.ChunksTotal))
}

func formatEvent(e Event) string {
	label := strings.ToUpper(string(e.Type))
	switch e.Type {
	case ChunkDownloaded:
		return fmt.Sprintf("%-17s %s chunk %d (%d/%d)", label, shortHash(e.InfoHash), e.ChunkIndex, e.ChunksDone, e.ChunksTotal)
	case DownloadComplete:
		return tuiGood.Render(fmt.Sprintf("%-17s %s %s", label, shortHash(e.InfoHash), e.FileName))
	case PieceServed:
		return fmt.Sprintf("%-17s %s chunk %d -> %s", label, shortHash(e.InfoHash), e.ChunkIndex, e.PeerAddr)
	case BlueprintLoaded:
		return fmt.Sprintf("%-17s %s %s", label, shortHash(e.InfoHash), e.FileName)
	case PeerConnected, PeerDisconnected:
		return fmt.Sprintf("%-17s %s", label, e.PeerAddr)
	default:
		if e.Err != nil {
			return tuiBad.Render(fmt.Sprintf("%-17s %v", label, e.Err))
		}
		return label
	}
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	if n <= 1 {
		return s[:n]
	}
	return s[:n-1] + "…"
}

func runTUI(rt *appRuntime, feed *eventFeed, logger *tuiLogger) error {
	model := newTUIModel(rt, feed, logger)
	_, err := tea.NewProgram(model).Run()
	return err
}
