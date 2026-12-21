package discordgo

import (
	"bytes"
	"compress/zlib"
	"encoding/json"
	"io"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

const testReady = `{"v":9,"session_id":"s1","resume_gateway_url":"wss://r","user":{"id":"1","username":"me"},"users":[{"id":"2","username":"a"},{"id":"3","username":"b"}],` +
	`"unknown":{"deep":[1,{"x":null}]},"sessions":[{"session_id":"all","status":"online"}],` +
	`"guilds":[{"channels":[{"id":"11","type":0,"name":"general","permission_overwrites":[{"id":"10","type":0,"allow":"8","deny":"0"}]}],"roles":[{"id":"10","name":"@everyone","permissions":"104"}],"emojis":[{"id":"12","name":"e"}],"stickers":[{"id":"13","name":"s"}],"threads":[{"id":"14","type":11,"parent_id":"11"}],"id":"10","member_count":5,"properties":{"id":"10","name":"One","icon":"i1","owner_id":"2"}},` +
	`{"id":"20","channels":[{"id":"21","type":0}],"roles":[{"id":"20","name":"@everyone"}],"properties":{"id":"20","name":"Two","icon":"i2"}}],` +
	`"merged_members":[[{"user_id":"1","roles":["10"]}],[{"user_id":"1","roles":[]}]],"private_channels":[{"id":"31","type":1,"recipient_ids":["2"],"last_message_id":"5"}],` +
	`"relationships":[{"id":"2","type":1}],"read_state":{"version":1,"partial":false,"entries":[{"id":"31","last_message_id":"5","mention_count":0},{"id":"11","last_message_id":7}]},` +
	`"user_guild_settings":{"version":1,"partial":false,"entries":[{"guild_id":"10","muted":true,"channel_overrides":[]}]}}`

func readyFrame(d string) string { return `{"t":"READY","s":1,"op":0,"d":` + d + `}` }

func frameSession(frames string) *Session {
	return &Session{zlibReader: io.NopCloser(strings.NewReader(frames))}
}

func oldDecode(t *testing.T, d string) (*Ready, error) {
	t.Helper()
	want := &Ready{}
	return want, json.Unmarshal([]byte(d), want)
}

func TestReadFrameReadyIsWhatUnmarshalGives(t *testing.T) {
	for name, d := range map[string]string{
		"plain":            testReady,
		"no guilds":        `{"v":9,"user":{"id":"1"}}`,
		"null guilds":      `{"v":9,"guilds":null}`,
		"empty guilds":     `{"v":9,"guilds":[]}`,
		"folded names":     strings.Replace(testReady, `"session_id":"s1"`, `"Session_ID":"s1"`, 1),
		"duplicate name":   strings.Replace(testReady, `"v":9`, `"v":8,"v":9`, 1),
		"invalid utf8":     strings.Replace(testReady, `"username":"me"`, "\"username\":\"m\xffe\"", 1),
		"bad field":        strings.Replace(testReady, `"session_id":"s1"`, `"session_id":"s1","notes":[1],"required_action":{"a":1}`, 1),
		"bad nested field": strings.Replace(testReady, `"username":"a"`, `"username":{"a":[1]}`, 1),
		"bad guild field":  strings.Replace(testReady, `"member_count":5`, `"member_count":"five"`, 1),
	} {
		t.Run(name, func(t *testing.T) {
			want, wantErr := oldDecode(t, d)
			s := frameSession(readyFrame(d))
			logged := false
			s.LogLevel = LogError
			s.Logger = func(int, int, string, ...any) { logged = true }
			e, err := s.readFrame()
			if err != nil {
				t.Fatal(err)
			}
			if e.Type != "READY" || e.Sequence != 1 || e.Operation != 0 || len(e.RawData) != 0 {
				t.Fatalf("envelope: %+v", e)
			}
			if !reflect.DeepEqual(want, e.Struct) {
				a, _ := json.Marshal(want)
				b, _ := json.Marshal(e.Struct)
				t.Fatalf("READY differs\nwant %s\ngot  %s", a, b)
			}
			if logged != (wantErr != nil) {
				t.Fatalf("logged an error: %v, unmarshal error: %v", logged, wantErr)
			}
		})
	}
}

func TestReadFrameOtherFrames(t *testing.T) {
	s := frameSession(`{"t":null,"s":null,"op":10,"d":{"heartbeat_interval":41250}}` + "\n" +
		`{"op":0,"s":2,"d":` + testReady + `,"t":"READY"}` +
		`{"t":"TYPING_START","s":3,"op":0,"d":{"user_id":"2"},"extra":[1]}{"t":null,"s":null,"op":11,"d":null}`)
	want := []Event{{Operation: 10, RawData: json.RawMessage(`{"heartbeat_interval":41250}`)}, {Sequence: 2, Type: "READY", RawData: json.RawMessage(testReady)},
		{Sequence: 3, Type: "TYPING_START", RawData: json.RawMessage(`{"user_id":"2"}`)}, {Operation: 11, RawData: json.RawMessage("null")}}
	for i := range want {
		e, err := s.readFrame()
		if err != nil {
			t.Fatal(i, err)
		}
		if !reflect.DeepEqual(*e, want[i]) {
			t.Fatalf("frame %d: %+v", i, e)
		}
	}
	if _, err := s.readFrame(); err == nil {
		t.Fatal("no error at the end of the stream")
	}
	frame := readyFrame(testReady)
	for _, cut := range []int{1, 20, 40, 300, len(frame) - 1} {
		if _, err := frameSession(frame[:cut]).readFrame(); err == nil {
			t.Fatalf("no error for a stream cut at %d", cut)
		}
	}
}

func keepOnly(ids ...string) func(string) bool {
	return func(id string) bool {
		for _, k := range ids {
			if k == id {
				return true
			}
		}
		return false
	}
}

func readyState(t *testing.T, keep func(string) bool) *Session {
	t.Helper()
	s := frameSession(readyFrame(testReady))
	s.State, s.StateEnabled, s.KeepGuild = NewState(), true, keep
	e, err := s.readFrame()
	if err != nil {
		t.Fatal(err)
	}
	s.onInterface(e.Struct)
	return s
}

func TestKeepGuildReady(t *testing.T) {
	s := readyState(t, keepOnly("20"))
	bare, _ := s.State.Guild("10")
	if bare == nil || !bare.ContentSkipped || bare.Name != "One" || bare.Icon != "i1" || bare.OwnerID != "2" || bare.MemberCount != 5 {
		t.Fatalf("bare guild: %+v", bare)
	}
	if bare.Channels != nil || bare.Roles != nil || bare.Emojis != nil || bare.Stickers != nil || bare.Threads != nil {
		t.Fatalf("content kept: %+v", bare)
	}
	whole, _ := s.State.Guild("20")
	if whole == nil || whole.ContentSkipped || len(whole.Channels) != 1 || len(whole.Roles) != 1 {
		t.Fatalf("kept guild: %+v", whole)
	}
	if _, err := s.State.Channel("11"); err != ErrStateNotFound {
		t.Fatal("channel of a skipped guild in state")
	}
	if ch, err := s.State.Channel("21"); err != nil || ch.GuildID != "20" {
		t.Fatal("channel of a kept guild not in state", err)
	}
	if dm, err := s.State.Channel("31"); err != nil || len(dm.Recipients) != 1 || dm.Recipients[0].Username != "a" {
		t.Fatal("private channel changed", err)
	}
	if len(s.State.ReadState.Entries) != 2 || len(s.State.Relationships) != 1 {
		t.Fatal("read states or relationships changed")
	}
}

func TestKeepGuildEvents(t *testing.T) {
	s := readyState(t, keepOnly("20"))
	create := &GuildCreate{&Guild{ID: "40", Name: "Four", Roles: []*Role{{ID: "40"}}, Channels: []*Channel{{ID: "41"}}}}
	s.onInterface(create)
	if len(create.Roles) != 1 || len(create.Channels) != 1 {
		t.Fatal("the event itself was changed")
	}
	if g, _ := s.State.Guild("40"); g == nil || g.Name != "Four" || !g.ContentSkipped || g.Roles != nil || g.Channels != nil {
		t.Fatalf("state: %+v", g)
	}
	for _, id := range []string{"40", "20"} {
		s.onInterface(&ChannelCreate{&Channel{ID: id + "1", GuildID: id}})
		s.onInterface(&ThreadCreate{Channel: &Channel{ID: id + "2", GuildID: id, Type: ChannelTypeGuildPublicThread}})
		s.onInterface(&GuildRoleCreate{&GuildRole{GuildID: id, Role: &Role{ID: id + "3"}}})
		s.onInterface(&PresenceUpdate{GuildID: id, Presence: Presence{Status: StatusOnline, User: &User{ID: "9"}}})
		_, chErr := s.State.Channel(id + "1")
		_, thErr := s.State.Channel(id + "2")
		_, roErr := s.State.Role(id, id+"3")
		_, meErr := s.State.Member(id, "9")
		for _, err := range []error{chErr, thErr, roErr, meErr} {
			if (err == nil) != (id == "20") {
				t.Fatalf("guild %s: %v", id, err)
			}
		}
	}
	s.onInterface(&ChannelCreate{&Channel{ID: "50", Type: ChannelTypeDM}})
	if _, err := s.State.Channel("50"); err != nil {
		t.Fatal("a new DM must reach the state:", err)
	}
	// Kept from now on: an update has no channels, so the guild is still known to be incomplete.
	s.KeepGuild = nil
	s.onInterface(&GuildUpdate{&Guild{ID: "40", Name: "New"}})
	if g, _ := s.State.Guild("40"); g.Name != "New" || !g.ContentSkipped {
		t.Fatalf("after update: %+v", g)
	}
	s.onInterface(&GuildCreate{&Guild{ID: "40", Name: "New", Channels: []*Channel{{ID: "41"}}}})
	if g, _ := s.State.Guild("40"); g.ContentSkipped || len(g.Channels) != 1 {
		t.Fatalf("after create: %+v", g)
	}
}

func TestBigReadyLeavesNoBuffer(t *testing.T) {
	var in bytes.Buffer
	z := zlib.NewWriter(&in)
	_, _ = io.WriteString(z, readyFrame(`{"v":9,"experiments":["`+strings.Repeat("x", 1000)+strings.Repeat(`","y`, 4<<20)+`"]}`))
	_ = z.Close()
	r, err := zlib.NewReader(&in)
	if err != nil {
		t.Fatal(err)
	}
	s := &Session{zlibReader: r}
	heap := func() uint64 {
		runtime.GC()
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return m.HeapAlloc
	}
	before := heap()
	e, err := s.readFrame()
	if err != nil {
		t.Fatal(err)
	}
	if after := heap(); after > before+1<<20 {
		t.Fatalf("%d KiB still held after READY", (after-before)>>10)
	}
	runtime.KeepAlive(s)
	runtime.KeepAlive(e)
}
