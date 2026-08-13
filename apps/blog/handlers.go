package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"

	"github.com/gyeongm/contrabass/raft"
	"github.com/gyeongm/contrabass/storage"
)

type BlogServer struct {
	log *raft.Log
	sm  *storage.StateMachine
	wal *storage.WAL
}

func NewBlogServer(log *raft.Log, sm *storage.StateMachine, wal *storage.WAL) *BlogServer {
	return &BlogServer{log: log, sm: sm, wal: wal}
}

// propose writes a command through the log (journal-based write path)
func (b *BlogServer) propose(cmd storage.Command) error {
	cmdBytes, err := json.Marshal(cmd)
	if err != nil {
		return err
	}

	entry := b.log.Append(cmdBytes)

	// WAL persist
	if b.wal != nil {
		if err := b.wal.Append(entry); err != nil {
			return fmt.Errorf("WAL: %w", err)
		}
	}

	// Apply to state machine
	_, err = b.sm.Apply(cmd, entry.Index)
	return err
}

// --- Post handlers ---

func (b *BlogServer) handleListPosts(w http.ResponseWriter, r *http.Request) {
	keys, err := b.sm.ListKeys("blog", "posts")
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}

	var posts []Post
	for _, key := range keys {
		doc, err := b.sm.Get("blog", "posts", key)
		if err != nil {
			continue
		}
		var p Post
		json.Unmarshal(doc.Current.Value, &p)
		posts = append(posts, p)
	}

	// Sort by created_at descending
	sort.Slice(posts, func(i, j int) bool {
		return posts[i].CreatedAt > posts[j].CreatedAt
	})

	writeJSON(w, 200, posts)
}

func (b *BlogServer) handleGetPost(w http.ResponseWriter, r *http.Request) {
	slug := r.PathValue("slug")
	doc, err := b.sm.Get("blog", "posts", slug)
	if err != nil {
		writeErr(w, 404, "post not found")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write(doc.Current.Value)
}

func (b *BlogServer) handleCreatePost(w http.ResponseWriter, r *http.Request) {
	var p Post
	if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
		writeErr(w, 400, "invalid JSON")
		return
	}

	if p.Slug == "" || p.Title == "" {
		writeErr(w, 400, "slug and title required")
		return
	}
	if p.CreatedAt == "" {
		p.CreatedAt = now()
	}
	p.UpdatedAt = p.CreatedAt

	value, _ := json.Marshal(p)
	err := b.propose(storage.Command{
		Op:       "put",
		Database: "blog",
		Table:    "posts",
		Key:      p.Slug,
		Value:    value,
	})
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}

	writeJSON(w, 201, map[string]string{"created": p.Slug})
}

func (b *BlogServer) handleUpdatePost(w http.ResponseWriter, r *http.Request) {
	slug := r.PathValue("slug")

	// Read existing
	existing, err := b.sm.Get("blog", "posts", slug)
	if err != nil {
		writeErr(w, 404, "post not found")
		return
	}

	var p Post
	json.Unmarshal(existing.Current.Value, &p)

	// Merge updates
	var updates Post
	json.NewDecoder(r.Body).Decode(&updates)
	if updates.Title != "" {
		p.Title = updates.Title
	}
	if updates.Content != "" {
		p.Content = updates.Content
	}
	if updates.Tags != nil {
		p.Tags = updates.Tags
	}
	p.UpdatedAt = now()

	value, _ := json.Marshal(p)
	err = b.propose(storage.Command{
		Op:       "put",
		Database: "blog",
		Table:    "posts",
		Key:      slug,
		Value:    value,
	})
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}

	writeJSON(w, 200, p)
}

func (b *BlogServer) handleDeletePost(w http.ResponseWriter, r *http.Request) {
	slug := r.PathValue("slug")
	err := b.propose(storage.Command{
		Op:       "delete",
		Database: "blog",
		Table:    "posts",
		Key:      slug,
	})
	if err != nil {
		writeErr(w, 404, err.Error())
		return
	}
	writeJSON(w, 200, map[string]string{"deleted": slug})
}

// --- Comment handlers ---

func (b *BlogServer) handleListComments(w http.ResponseWriter, r *http.Request) {
	slug := r.PathValue("slug")

	keys, err := b.sm.ListKeys("blog", "comments")
	if err != nil {
		writeJSON(w, 200, []Comment{})
		return
	}

	var comments []Comment
	prefix := slug + ":"
	for _, key := range keys {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		doc, err := b.sm.Get("blog", "comments", key)
		if err != nil {
			continue
		}
		var c Comment
		json.Unmarshal(doc.Current.Value, &c)
		comments = append(comments, c)
	}

	sort.Slice(comments, func(i, j int) bool {
		return comments[i].CreatedAt < comments[j].CreatedAt
	})

	if comments == nil {
		comments = []Comment{}
	}
	writeJSON(w, 200, comments)
}

func (b *BlogServer) handleCreateComment(w http.ResponseWriter, r *http.Request) {
	slug := r.PathValue("slug")

	// Verify post exists
	if _, err := b.sm.Get("blog", "posts", slug); err != nil {
		writeErr(w, 404, "post not found")
		return
	}

	var c Comment
	if err := json.NewDecoder(r.Body).Decode(&c); err != nil {
		writeErr(w, 400, "invalid JSON")
		return
	}

	if c.Author == "" || c.Content == "" {
		writeErr(w, 400, "author and content required")
		return
	}

	c.PostSlug = slug
	c.ID = fmt.Sprintf("%d", b.log.LastIndex()+1) // simple ID
	c.CreatedAt = now()

	key := slug + ":" + c.ID
	value, _ := json.Marshal(c)
	err := b.propose(storage.Command{
		Op:       "put",
		Database: "blog",
		Table:    "comments",
		Key:      key,
		Value:    value,
	})
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}

	writeJSON(w, 201, c)
}

// --- Helpers ---

func writeJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
