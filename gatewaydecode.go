package discordgo

import (
	"bytes"
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
)

// Knows: gateway frames are decoded straight from the inflater, one decoder per frame. A decoder's buffer never
// shrinks, so one kept for the whole connection holds on to the size of READY (tens of MB on a large account)
// until the next reconnection.

// readFrame decodes the next event of the zlib stream. The payload is left in RawData for the caller to unmarshal,
// except READY's: it is decoded into Struct as it is inflated and never held as text (RawData is empty).
func (s *Session) readFrame() (*Event, error) {
	var in io.Reader = s.zlibReader
	if len(s.zlibRest) > 0 {
		in = io.MultiReader(bytes.NewReader(s.zlibRest), s.zlibReader)
	}
	d := jsontext.NewDecoder(in, json.DefaultOptionsV1())
	e := &Event{}
	if tok, err := d.ReadToken(); err != nil {
		return nil, err
	} else if tok.Kind() != '{' {
		return nil, fmt.Errorf("gateway frame is a %s, not an object", tok.Kind())
	}
	for d.PeekKind() != '}' {
		tok, err := d.ReadToken()
		if err != nil {
			return nil, err
		}
		switch name := tok.String(); {
		case name == "d" && e.Type == "READY":
			ready := &Ready{}
			if err = s.decodeReady(d, ready); isTypeError(err) && d.StackDepth() == 1 {
				// READY must fire even when one of its fields isn't what we expect.
				s.log(LogError, "error unmarshalling READY event, %s", err)
				err = nil
			}
			e.Struct = ready
		case name == "d":
			var raw jsontext.Value
			raw, err = d.ReadValue()
			e.RawData = bytes.Clone(raw)
		case name == "op":
			err = jsonv2.UnmarshalDecode(d, &e.Operation)
		case name == "s":
			err = jsonv2.UnmarshalDecode(d, &e.Sequence)
		case name == "t":
			err = jsonv2.UnmarshalDecode(d, &e.Type)
		default:
			err = d.SkipValue()
		}
		if err != nil {
			return nil, err
		}
	}
	if _, err := d.ReadToken(); err != nil {
		return nil, err
	}
	// Discord sends one event per frame; whatever would follow belongs to the next one.
	s.zlibRest = bytes.Clone(bytes.TrimSpace(d.UnreadBuffer()))
	return e, nil
}

func isTypeError(err error) bool {
	var v1 *json.UnmarshalTypeError
	var v2 *jsonv2.SemanticError
	return errors.As(err, &v1) || errors.As(err, &v2)
}

// decodeReady decodes READY from d. Guilds go one at a time, so that only one is ever held as text, and those the
// session doesn't keep (see KeepGuild) are decoded without their content.
func (s *Session) decodeReady(d *jsontext.Decoder, ready *Ready) error {
	var guildErr error
	guilds := jsonv2.UnmarshalFromFunc(func(d *jsontext.Decoder, out *[]*Guild) error {
		if d.PeekKind() != '[' {
			return d.SkipValue()
		}
		if _, err := d.ReadToken(); err != nil {
			return err
		}
		list := []*Guild{}
		for d.PeekKind() != ']' {
			raw, err := d.ReadValue()
			if err != nil {
				return err
			}
			guild, err := s.decodeGuild(raw)
			if err != nil && guildErr == nil {
				guildErr = err
			}
			if guild != nil {
				list = append(list, guild)
			}
		}
		*out = list
		_, err := d.ReadToken()
		return err
	})
	err := jsonv2.UnmarshalDecode(d, ready, jsonv2.WithUnmarshalers(guilds))
	if err == nil {
		err = guildErr
	}
	return err
}

func (s *Session) decodeGuild(raw []byte) (*Guild, error) {
	if bytes.Equal(raw, []byte("null")) {
		return nil, nil
	}
	guild := &Guild{}
	if s.KeepGuild != nil {
		var head struct {
			ID string `json:"id"`
		}
		_ = json.Unmarshal(raw, &head)
		if !s.keepsGuild(head.ID) {
			guild.ContentSkipped = true
			return guild, json.Unmarshal(raw, &guildWithoutContent{Guild: guild})
		}
	}
	return guild, json.Unmarshal(raw, guild)
}

// guildWithoutContent decodes a guild's own fields and skips the lists of what is in it, without allocating them.
type guildWithoutContent struct {
	*Guild
	Roles          skippedValue `json:"roles"`
	Emojis         skippedValue `json:"emojis"`
	Stickers       skippedValue `json:"stickers"`
	Members        skippedValue `json:"members"`
	Presences      skippedValue `json:"presences"`
	Channels       skippedValue `json:"channels"`
	Threads        skippedValue `json:"threads"`
	VoiceStates    skippedValue `json:"voice_states"`
	StageInstances skippedValue `json:"stage_instances"`
}

type skippedValue struct{}

func (*skippedValue) UnmarshalJSONFrom(d *jsontext.Decoder) error { return d.SkipValue() }

func (s *Session) keepsGuild(guildID string) bool {
	return guildID == "" || s.KeepGuild == nil || s.KeepGuild(guildID)
}

func (s *Session) stateGuild(guild *Guild) *Guild {
	if s.keepsGuild(guild.ID) {
		return guild
	}
	return guild.withoutContent()
}

// withoutContent is what the state holds of a guild the session doesn't keep. The event's own guild is left whole
// for its handlers.
func (g *Guild) withoutContent() *Guild {
	bare := *g
	bare.Roles, bare.Emojis, bare.Stickers, bare.Members, bare.Presences = nil, nil, nil, nil, nil
	bare.Channels, bare.Threads, bare.VoiceStates, bare.StageInstances = nil, nil, nil, nil
	bare.ContentSkipped = true
	return &bare
}

// contentGuildID is the guild whose content an event changes, or "" for any other event.
func contentGuildID(i any) string {
	switch t := i.(type) {
	case *GuildMembersChunk:
		return t.GuildID
	case *GuildRoleCreate:
		return t.GuildID
	case *GuildRoleUpdate:
		return t.GuildID
	case *GuildRoleDelete:
		return t.GuildID
	case *GuildEmojisUpdate:
		return t.GuildID
	case *GuildStickersUpdate:
		return t.GuildID
	case *GuildMemberAdd:
		return t.GuildID
	case *GuildMemberUpdate:
		return t.GuildID
	case *GuildMemberRemove:
		return t.GuildID
	case *ChannelCreate:
		return t.GuildID
	case *ChannelUpdate:
		return t.GuildID
	case *ChannelDelete:
		return t.GuildID
	case *ThreadCreate:
		return t.GuildID
	case *ThreadUpdate:
		return t.GuildID
	case *ThreadDelete:
		return t.GuildID
	case *ThreadMemberUpdate:
		return t.GuildID
	case *ThreadMembersUpdate:
		return t.GuildID
	case *ThreadListSync:
		return t.GuildID
	case *VoiceStateUpdate:
		return t.GuildID
	case *PresenceUpdate:
		return t.GuildID
	}
	return ""
}
