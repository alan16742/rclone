package baidudrive

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/baidudrive/api"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/fs/object"
	"github.com/rclone/rclone/lib/oauthutil"
	"github.com/rclone/rclone/lib/pacer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type roundTripper func(*http.Request) (*http.Response, error)

func (fn roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }

func reply(t *testing.T, w http.ResponseWriter, value any) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	assert.NoError(t, json.NewEncoder(w).Encode(value))
}

func testFs(t *testing.T, root string, handler http.HandlerFunc, overrides ...configmap.Simple) (*Fs, configmap.Simple, error) {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	dest, err := url.Parse(srv.URL)
	require.NoError(t, err)
	client := srv.Client()
	base := client.Transport
	client.Transport = roundTripper(func(r *http.Request) (*http.Response, error) {
		r = r.Clone(r.Context())
		r.URL.Scheme, r.URL.Host = dest.Scheme, dest.Host
		return base.RoundTrip(r)
	})
	info, err := fs.Find("baidudrive")
	require.NoError(t, err)
	m := configmap.Simple{
		"chunk_size": "4Mi", "encoding": fmt.Sprint(info.Options.Get("encoding").Default),
		"client_id": "test-client", "client_secret": "test-secret", "token_url": srv.URL + "/token",
		"token": `{"access_token":"test-token","refresh_token":"test-refresh","expiry":"2100-01-01T00:00:00Z"}`,
	}
	for _, override := range overrides {
		for k, v := range override {
			m[k] = v
		}
	}
	remote, err := newFs(context.Background(), "test-baidudrive", root, m, client)
	if remote == nil {
		return nil, m, err
	}
	f := remote.(*Fs)
	f.pacer.SetCalculator(pacer.NewDefault(pacer.MinSleep(time.Microsecond), pacer.MaxSleep(time.Millisecond)))
	return f, m, err
}

func TestRegistration(t *testing.T) {
	info, err := fs.Find("baidudrive")
	require.NoError(t, err)
	assert.Equal(t, "Baidu Netdisk", info.Description)
	assert.Equal(t, "baidudrive", info.Prefix)
	assert.Equal(t, "RCLONE_BAIDUDRIVE_CHUNK_SIZE", info.Options.Get("chunk_size").EnvVarName(info.Prefix))
}

func TestOAuthRedirect(t *testing.T) {
	ctx := context.Background()
	info, err := fs.Find("baidudrive")
	require.NoError(t, err)
	out, err := info.Config(ctx, "test-baidudrive", configmap.Simple{}, fs.ConfigIn{})
	require.NoError(t, err)
	opt, ok := out.OAuth.(*oauthutil.Options)
	require.True(t, ok)
	oauth := opt.OAuth2Config.MakeOauth2Config()
	const redirectURL = "https://oauth.rclone.org"
	authURL, err := url.Parse(oauth.AuthCodeURL("test-state"))
	require.NoError(t, err)
	assert.Equal(t, redirectURL, authURL.Query().Get("redirect_uri"))
	assert.Equal(t, "test-state", authURL.Query().Get("state"))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.NoError(t, r.ParseForm())
		assert.Equal(t, "authorization_code", r.PostForm.Get("grant_type"))
		assert.Equal(t, "test-code", r.PostForm.Get("code"))
		assert.Equal(t, redirectURL, r.PostForm.Get("redirect_uri"))
		reply(t, w, map[string]any{"access_token": "test-token", "token_type": "Bearer", "expires_in": 3600})
	}))
	defer srv.Close()
	oauth.Endpoint.TokenURL = srv.URL
	token, err := oauth.Exchange(ctx, "test-code")
	require.NoError(t, err)
	assert.Equal(t, "test-token", token.AccessToken)
}

func TestRootAndMetadata(t *testing.T) {
	for _, tc := range []struct {
		name, root, response, wantRoot string
		wantErr                        error
	}{
		{"Directory", "/apps/test/", `{"info":[{"path":"/apps/test","isdir":1}]}`, "apps/test", nil},
		{"Missing", "apps/missing", `{"errno":-9}`, "apps/missing", nil},
		{"MissingItem", "apps/missing", `{"info":[{"errno":-9}]}`, "apps/missing", nil},
		{"MissingBatch", "apps/missing", `{"errno":12,"info":[{"errno":-9}]}`, "apps/missing", nil},
		{"File", "apps/test.txt", `{"info":[{"path":"/apps/test.txt","fs_id":123}]}`, "apps", fs.ErrorIsFile},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, _, err := testFs(t, tc.root, func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "POST", r.Method)
				assert.Equal(t, "filemetas", r.URL.Query().Get("method"))
				assert.Equal(t, "test-token", r.URL.Query().Get("access_token"))
				assert.NoError(t, r.ParseForm())
				var targets []string
				assert.NoError(t, json.Unmarshal([]byte(r.PostForm.Get("target")), &targets))
				assert.Equal(t, []string{"/" + strings.Trim(tc.root, "/")}, targets)
				_, _ = io.WriteString(w, tc.response)
			})
			require.ErrorIs(t, err, tc.wantErr)
			require.NotNil(t, f)
			assert.Equal(t, tc.wantRoot, f.Root())
		})
	}
	f, _, err := testFs(t, "apps/test", func(w http.ResponseWriter, r *http.Request) { reply(t, w, map[string]any{"errno": -7}) })
	assert.Nil(t, f)
	require.ErrorContains(t, err, "-7")
	_, err = NewFs(context.Background(), "bad", "", configmap.Simple{"chunk_size": "8Mi"})
	require.ErrorContains(t, err, "chunk_size")
}

func TestListPaginationAndEncoding(t *testing.T) {
	calls := 0
	f, _, err := testFs(t, "", func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "list", r.URL.Query().Get("method"))
		assert.Equal(t, "/apps/测试", r.URL.Query().Get("dir"))
		assert.Equal(t, "1000", r.URL.Query().Get("limit"))
		var entries []map[string]any
		if calls == 0 {
			assert.Equal(t, "0", r.URL.Query().Get("start"))
			for i := range listLimit {
				entries = append(entries, map[string]any{"path": fmt.Sprintf("/apps/测试/file%04d", i), "fs_id": i + 1, "size": 12, "local_mtime": 100, "server_mtime": 200})
			}
		} else {
			assert.Equal(t, "1000", r.URL.Query().Get("start"))
			entries = append(entries, map[string]any{"path": "/apps/测试/dir？", "fs_id": 1001, "isdir": 1, "server_mtime": 200})
		}
		calls++
		reply(t, w, map[string]any{"list": entries})
	})
	require.NoError(t, err)
	f.root = "apps/测试"
	entries, err := f.List(context.Background(), "")
	require.NoError(t, err)
	require.Len(t, entries, listLimit+1)
	assert.Equal(t, 2, calls)
	assert.Equal(t, "file0000", entries[0].Remote())
	assert.Equal(t, time.Unix(100, 0), entries[0].ModTime(context.Background()))
	assert.Equal(t, "dir?", entries[listLimit].Remote())
	assert.Implements(t, (*fs.Directory)(nil), entries[listLimit])
	assert.Equal(t, "/apps/测试/file？.txt", f.absPath("file?.txt"))
	assert.Equal(t, "/apps/测试/dir．/file．", f.absPath("dir./file."))
	assert.Equal(t, hash.Set(hash.None), f.Hashes())
	_, err = entries[0].(fs.Object).Hash(context.Background(), hash.MD5)
	assert.ErrorIs(t, err, hash.ErrUnsupported)
}

func TestRootFolder(t *testing.T) {
	f, _, err := testFs(t, "child", func(w http.ResponseWriter, r *http.Request) {
		assert.NoError(t, r.ParseForm())
		var targets []string
		assert.NoError(t, json.Unmarshal([]byte(r.PostForm.Get("target")), &targets))
		assert.Equal(t, []string{"/apps/test/child"}, targets)
		reply(t, w, map[string]any{"info": []api.Item{{Path: targets[0], IsDir: 1}}})
	}, configmap.Simple{"root_folder": "/apps/test"})
	require.NoError(t, err)
	assert.Equal(t, "child", f.Root())
	assert.Equal(t, "/apps/test/child/file", f.absPath("file"))
}

func TestObjectNotFoundAndDirectory(t *testing.T) {
	for _, tc := range []struct {
		response string
		want     error
	}{
		{`{"errno":-9}`, fs.ErrorObjectNotFound},
		{`{"info":[]}`, fs.ErrorObjectNotFound},
		{`{"info":[{"errno":"31066"}]}`, fs.ErrorObjectNotFound},
		{`{"errno":12,"info":[{"errno":-9}]}`, fs.ErrorObjectNotFound},
		{`{"info":[{"isdir":1}]}`, fs.ErrorIsDir},
	} {
		t.Run(tc.response, func(t *testing.T) {
			f, _, err := testFs(t, "", func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, tc.response) })
			require.NoError(t, err)
			_, err = f.NewObject(context.Background(), "missing")
			assert.ErrorIs(t, err, tc.want)
		})
	}
}

func TestMkdirAndRmdir(t *testing.T) {
	dirs := map[string]bool{"/apps": true, "/apps/test": true}
	creates, deletes := []string{}, []string{}
	nonempty := true
	f, _, err := testFs(t, "", func(w http.ResponseWriter, r *http.Request) {
		assert.NoError(t, r.ParseForm())
		switch r.URL.Query().Get("method") {
		case "filemetas":
			var targets []string
			assert.NoError(t, json.Unmarshal([]byte(r.PostForm.Get("target")), &targets))
			if dirs[targets[0]] {
				reply(t, w, map[string]any{"info": []map[string]any{{"path": targets[0], "isdir": 1}}})
			} else {
				reply(t, w, map[string]any{"errno": -9})
			}
		case "create":
			p := r.PostForm.Get("path")
			assert.True(t, dirs[path.Dir(p)])
			assert.Equal(t, "1", r.PostForm.Get("isdir"))
			assert.Equal(t, "0", r.PostForm.Get("rtype"))
			dirs[p] = true
			creates = append(creates, p)
			reply(t, w, map[string]any{"isdir": 1, "path": p})
		case "list":
			if nonempty {
				reply(t, w, map[string]any{"list": []map[string]any{{"path": "/apps/test/a/b/file"}}})
			} else {
				reply(t, w, map[string]any{"list": []any{}})
			}
		case "filemanager":
			assert.Equal(t, "delete", r.URL.Query().Get("opera"))
			assert.Equal(t, "0", r.PostForm.Get("async"))
			assert.Empty(t, r.PostForm.Get("ondup"))
			assert.NoError(t, json.Unmarshal([]byte(r.PostForm.Get("filelist")), &deletes))
			reply(t, w, map[string]any{"info": []map[string]any{{"errno": 0}}})
		default:
			t.Errorf("unexpected request %s", r.URL)
		}
	})
	require.NoError(t, err)
	f.root = "apps/test"
	ctx := context.Background()
	require.NoError(t, f.Mkdir(ctx, "a/b"))
	assert.Equal(t, []string{"/apps/test/a", "/apps/test/a/b"}, creates)
	require.NoError(t, f.Mkdir(ctx, "a/b"))
	assert.Len(t, creates, 2)
	assert.ErrorIs(t, f.Rmdir(ctx, "a/b"), fs.ErrorDirectoryNotEmpty)
	assert.Empty(t, deletes)
	nonempty = false
	require.NoError(t, f.Rmdir(ctx, "a/b"))
	assert.Equal(t, []string{"/apps/test/a/b"}, deletes)
	nonempty = true
	require.NoError(t, f.Purge(ctx, "a"))
	assert.Equal(t, []string{"/apps/test/a"}, deletes)
	require.NoError(t, (&Object{fs: f, remote: "file"}).Remove(ctx))
	assert.Equal(t, []string{"/apps/test/file"}, deletes)
	assert.ErrorIs(t, f.Rmdir(ctx, "missing"), fs.ErrorDirNotFound)
}

func TestCopyAndMove(t *testing.T) {
	for _, operation := range []string{"copy", "move"} {
		t.Run(operation, func(t *testing.T) {
			calls := 0
			f, _, err := testFs(t, "", func(w http.ResponseWriter, r *http.Request) {
				assert.NoError(t, r.ParseForm())
				if r.URL.Query().Get("method") == "filemanager" {
					calls++
					assert.Equal(t, operation, r.URL.Query().Get("opera"))
					assert.Equal(t, "0", r.PostForm.Get("async"))
					assert.Equal(t, "overwrite", r.PostForm.Get("ondup"))
					var files []map[string]string
					assert.NoError(t, json.Unmarshal([]byte(r.PostForm.Get("filelist")), &files))
					assert.Equal(t, []map[string]string{{"path": "/apps/test/source", "dest": "/apps/test", "newname": "目标？"}}, files)
					reply(t, w, map[string]any{"info": []map[string]int{{"errno": 0}}})
					return
				}
				var targets []string
				assert.NoError(t, json.Unmarshal([]byte(r.PostForm.Get("target")), &targets))
				item := api.Item{Path: targets[0], IsDir: 1}
				if targets[0] == "/apps/test/目标？" {
					item.IsDir, item.ID, item.Size = 0, 456, 42
				}
				reply(t, w, map[string]any{"info": []api.Item{item}})
			})
			require.NoError(t, err)
			f.root = "apps/test"
			source := &Object{fs: f, remote: "source", item: api.Item{ID: 123, Size: 42}}
			var dest fs.Object
			if operation == "copy" {
				dest, err = f.Copy(context.Background(), source, "目标?")
			} else {
				dest, err = f.Move(context.Background(), source, "目标?")
			}
			require.NoError(t, err)
			assert.Equal(t, "目标?", dest.Remote())
			assert.Equal(t, int64(42), dest.Size())
			assert.Equal(t, "456", dest.(fs.IDer).ID())
			assert.Equal(t, 1, calls)
		})
	}
}

func TestFileManagerResults(t *testing.T) {
	for _, response := range []string{`{"info":[{"errno":-7}]}`, `{"errno":-7}`, `{"taskid":123}`, `{"info":[]}`} {
		f, _, err := testFs(t, "", func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, response) })
		require.NoError(t, err)
		require.Error(t, f.fileManager(context.Background(), "delete", []string{"/file"}))
	}
}

func TestUpload(t *testing.T) {
	for _, tc := range []struct {
		name           string
		data           []byte
		parts          []int
		retry, badHash bool
	}{
		{name: "SmallEmptyPartList", data: []byte("small file")},
		{name: "MultipartRetry", data: bytes.Repeat([]byte("a"), int(chunkSize)+31), parts: []int{0, 1}, retry: true},
		{name: "SelectiveParts", data: bytes.Repeat([]byte("b"), int(chunkSize)+31), parts: []int{1}},
		{name: "HashRetry", data: []byte("checksum verification"), parts: []int{0}, badHash: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			oldCache := config.GetCacheDir()
			require.NoError(t, config.SetCacheDir(t.TempDir()))
			t.Cleanup(func() { require.NoError(t, config.SetCacheDir(oldCache)) })
			var blocks []string
			for start := 0; start < len(tc.data); start += int(chunkSize) {
				blocks = append(blocks, fmt.Sprintf("%x", md5.Sum(tc.data[start:min(start+int(chunkSize), len(tc.data))])))
			}
			preCalls, partCalls, creates := 0, 0, 0
			var gotParts []int
			f, _, err := testFs(t, "", func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "test-token", r.URL.Query().Get("access_token"))
				switch r.URL.Query().Get("method") {
				case "filemetas":
					reply(t, w, map[string]any{"info": []map[string]any{{"path": "/apps/test", "isdir": 1}}})
				case "precreate", "create":
					assert.Equal(t, "POST", r.Method)
					assert.NoError(t, r.ParseForm())
					assert.Empty(t, r.URL.Query().Get("path"))
					assert.Equal(t, "/apps/test/中文？.txt", r.PostForm.Get("path"))
					assert.Equal(t, "3", r.PostForm.Get("rtype"))
					assert.Equal(t, "1234567890", r.PostForm.Get("local_mtime"))
					var got []string
					assert.NoError(t, json.Unmarshal([]byte(r.PostForm.Get("block_list")), &got))
					assert.Equal(t, blocks, got)
					if r.URL.Query().Get("method") == "precreate" {
						preCalls++
						if tc.retry && preCalls == 1 {
							w.WriteHeader(http.StatusServiceUnavailable)
							reply(t, w, map[string]any{"errno": 1})
							return
						}
						reply(t, w, map[string]any{"uploadid": "upload-test", "block_list": tc.parts, "return_type": 1})
					} else {
						creates++
						assert.Equal(t, "upload-test", r.PostForm.Get("uploadid"))
						reply(t, w, map[string]any{"fs_id": 123, "size": len(tc.data), "path": "/apps/test/中文？.txt"})
					}
				case "locateupload":
					assert.Equal(t, "d.pcs.baidu.com", r.Host)
					assert.Equal(t, "upload-test", r.URL.Query().Get("uploadid"))
					assert.Equal(t, "250528", r.URL.Query().Get("appid"))
					reply(t, w, map[string]any{"servers": []map[string]string{{"server": "http://insecure.example"}, {"server": "https://upload.example"}}})
				case "upload":
					partCalls++
					assert.Equal(t, "upload.example", r.Host)
					assert.Equal(t, "/rest/2.0/pcs/superfile2", r.URL.Path)
					var part int
					_, scanErr := fmt.Sscan(r.URL.Query().Get("partseq"), &part)
					assert.NoError(t, scanErr)
					mr, multipartErr := r.MultipartReader()
					if !assert.NoError(t, multipartErr) {
						return
					}
					file, multipartErr := mr.NextPart()
					if !assert.NoError(t, multipartErr) {
						return
					}
					assert.Equal(t, "file", file.FormName())
					data, readErr := io.ReadAll(file)
					assert.NoError(t, readErr)
					assert.Equal(t, tc.data[part*int(chunkSize):min((part+1)*int(chunkSize), len(tc.data))], data)
					assert.Greater(t, r.ContentLength, int64(len(data)))
					if tc.retry && partCalls == 1 {
						w.WriteHeader(http.StatusServiceUnavailable)
						reply(t, w, map[string]any{"error_code": 1})
						return
					}
					if tc.badHash && partCalls == 1 {
						reply(t, w, map[string]any{"md5": "wrong"})
						return
					}
					gotParts = append(gotParts, part)
					reply(t, w, map[string]any{"md5": blocks[part]})
				default:
					t.Errorf("unexpected request %s", r.URL)
				}
			})
			require.NoError(t, err)
			f.root = "apps/test"
			src := object.NewStaticObjectInfo("中文?.txt", time.Unix(1234567890, 0), int64(len(tc.data)), true, nil, f)
			o, err := f.Put(context.Background(), bytes.NewReader(tc.data), src)
			require.NoError(t, err)
			assert.Equal(t, int64(len(tc.data)), o.Size())
			assert.Equal(t, "123", o.(fs.IDer).ID())
			assert.Equal(t, src.ModTime(context.Background()), o.ModTime(context.Background()))
			wantParts := tc.parts
			if len(wantParts) == 0 {
				wantParts = []int{0}
			}
			assert.Equal(t, wantParts, gotParts)
			assert.Equal(t, 1, creates)
			entries, err := os.ReadDir(path.Join(config.GetCacheDir(), "baidudrive"))
			require.NoError(t, err)
			assert.Empty(t, entries)
		})
	}
}

func TestUploadValidation(t *testing.T) {
	f, _, err := testFs(t, "", func(w http.ResponseWriter, r *http.Request) { t.Errorf("unexpected network request: %s", r.URL) })
	require.NoError(t, err)
	oldCache := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(t.TempDir()))
	t.Cleanup(func() { require.NoError(t, config.SetCacheDir(oldCache)) })
	for _, tc := range []struct {
		size int64
		data string
		want error
	}{
		{0, "", fs.ErrorCantUploadEmptyFiles}, {-1, "", nil},
		{1024*int64(chunkSize) + 1, "", nil}, {3, "ab", io.EOF}, {2, "abc", nil},
	} {
		src := object.NewStaticObjectInfo("file", time.Now(), tc.size, true, nil, f)
		_, err := f.Put(context.Background(), strings.NewReader(tc.data), src)
		require.Error(t, err)
		if tc.want != nil {
			assert.ErrorIs(t, err, tc.want)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	src := object.NewStaticObjectInfo("file", time.Now(), 3, true, nil, f)
	_, err = f.Put(ctx, strings.NewReader("abc"), src)
	assert.ErrorIs(t, err, context.Canceled)
	entries, err := os.ReadDir(path.Join(config.GetCacheDir(), "baidudrive"))
	require.NoError(t, err)
	assert.Empty(t, entries)
}

func TestOpenRange(t *testing.T) {
	f, _, err := testFs(t, "", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/download" {
			assert.Equal(t, "sig=a%2fb&access_token=test-token", r.URL.RawQuery)
			assert.Equal(t, "pan.baidu.com", r.UserAgent())
			assert.Equal(t, "bytes=2-4", r.Header.Get("Range"))
			w.Header().Set("Content-Range", "bytes 2-4/6")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = io.WriteString(w, "234")
			return
		}
		assert.Equal(t, "[123]", r.URL.Query().Get("fsids"))
		assert.Equal(t, "1", r.URL.Query().Get("dlink"))
		reply(t, w, map[string]any{"list": []map[string]any{{"fs_id": 123, "dlink": "https://download.example/download?sig=a%2fb"}}})
	})
	require.NoError(t, err)
	o := &Object{fs: f, remote: "file", item: api.Item{ID: 123, Size: 6}}
	in, err := o.Open(context.Background(), &fs.RangeOption{Start: 2, End: 4})
	require.NoError(t, err)
	data, err := io.ReadAll(in)
	require.NoError(t, err)
	require.NoError(t, in.Close())
	assert.Equal(t, "234", string(data))
}

func TestOpenRejectsWrongContent(t *testing.T) {
	for _, ranged := range []bool{false, true} {
		f, _, err := testFs(t, "", func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/download" {
				_, _ = io.WriteString(w, "unexpected response")
				return
			}
			reply(t, w, map[string]any{"list": []map[string]any{{"dlink": "https://download.example/download"}}})
		})
		require.NoError(t, err)
		o := &Object{fs: f, item: api.Item{ID: 123, Size: 100}}
		var options []fs.OpenOption
		if ranged {
			options = append(options, &fs.RangeOption{Start: 2, End: 4})
		}
		in, err := o.Open(context.Background(), options...)
		require.Error(t, err)
		assert.Nil(t, in)
	}
}

func TestTokenRefreshAndQuota(t *testing.T) {
	refreshes, requests := 0, 0
	f, m, err := testFs(t, "", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token" {
			refreshes++
			assert.NoError(t, r.ParseForm())
			assert.Equal(t, "test-client", r.PostForm.Get("client_id"))
			assert.Equal(t, "test-refresh", r.PostForm.Get("refresh_token"))
			reply(t, w, map[string]any{"access_token": "fresh", "refresh_token": "new-refresh", "expires_in": 3600})
			return
		}
		requests++
		if requests == 1 {
			reply(t, w, map[string]any{"errno": 20016})
		} else {
			assert.Equal(t, "fresh", r.URL.Query().Get("access_token"))
			reply(t, w, map[string]any{"total": 100, "used": 60})
		}
	})
	require.NoError(t, err)
	usage, err := f.About(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(40), *usage.Free)
	assert.Equal(t, 1, refreshes)
	assert.Equal(t, 2, requests)
	assert.Contains(t, m["token"], "new-refresh")
}
