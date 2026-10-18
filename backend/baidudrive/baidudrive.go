// Package baidudrive implements Baidu Netdisk using its official Open Platform API.
package baidudrive

import (
	"context"
	"crypto/md5"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/rclone/rclone/backend/baidudrive/api"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/accounting"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/config/configstruct"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/rclone/rclone/fs/fshttp"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/lib/encoder"
	"github.com/rclone/rclone/lib/oauthutil"
	"github.com/rclone/rclone/lib/pacer"
	"github.com/rclone/rclone/lib/readers"
	"github.com/rclone/rclone/lib/rest"
	"golang.org/x/oauth2"
)

const (
	apiURL    = "https://pan.baidu.com"
	filePath  = "/rest/2.0/xpan/file"
	pcsURL    = "https://d.pcs.baidu.com"
	chunkSize = 4 * fs.Mebi
	listLimit = 1000
)

var oauthConfig = &oauthutil.Config{
	AuthURL:  "https://openapi.baidu.com/oauth/2.0/authorize",
	TokenURL: "https://openapi.baidu.com/oauth/2.0/token",
	// Baidu distinguishes empty and slash-only callback paths.
	RedirectURL: strings.TrimSuffix(oauthutil.RedirectPublicSecureURL, "/"),
	Scopes:      []string{"basic,netdisk"},
	AuthStyle:   oauth2.AuthStyleInParams,
}

func init() {
	options := append([]fs.Option(nil), oauthutil.SharedOptions...)
	options[0].Required = true
	options[0].Help = "Baidu Netdisk application AppKey.\n\nCreate your own application at https://pan.baidu.com/union/console/applist."
	options[1].Required = true
	options[1].Help = "Baidu Netdisk application SecretKey."
	fs.Register(&fs.RegInfo{
		Name:        "baidudrive",
		Description: "Baidu Netdisk",
		NewFs:       NewFs,
		Config: func(ctx context.Context, name string, m configmap.Mapper, in fs.ConfigIn) (*fs.ConfigOut, error) {
			return oauthutil.ConfigOut("", &oauthutil.Options{OAuth2Config: oauthConfig, NoOffline: true})
		},
		Options: append(options, fs.Option{
			Name:     "root_folder",
			Default:  "/",
			Help:     "Root directory in the account, for example /apps/MyApp.\n\nRemote paths are relative to this directory.",
			Advanced: true,
		}, fs.Option{
			Name:    "chunk_size",
			Default: chunkSize,
			Help: `Upload chunk size: 4Mi, 16Mi or 32Mi.

Use 4Mi for ordinary accounts, up to 16Mi for VIP and up to 32Mi for SVIP.
An upload can contain at most 1024 chunks. Baidu Netdisk also limits the
total file size according to your account membership.`,
			Advanced: true,
		}, fs.Option{
			Name:     config.ConfigEncoding,
			Help:     config.ConfigEncodingHelp,
			Default:  encoder.Display | encoder.EncodeWin | encoder.EncodeBackSlash | encoder.EncodeRightSpace | encoder.EncodeRightPeriod | encoder.EncodeInvalidUtf8,
			Advanced: true,
		}),
	})
}

// Options defines the configuration for this backend.
type Options struct {
	// RootFolder is the account directory containing this remote's root.
	RootFolder string `config:"root_folder"`
	// ChunkSize is the size of each upload part.
	ChunkSize fs.SizeSuffix `config:"chunk_size"`
	// Enc translates restricted file names.
	Enc encoder.MultiEncoder `config:"encoding"`
}

// Fs represents a Baidu Netdisk remote.
type Fs struct {
	name     string
	root     string
	opt      Options
	features *fs.Features
	srv      *rest.Client
	ts       *oauthutil.TokenSource
	pacer    *fs.Pacer
}

// Object represents a file in Baidu Netdisk.
type Object struct {
	fs     *Fs
	remote string
	item   api.Item
}

// NewFs constructs a remote, returning fs.ErrorIsFile when root names a file.
func NewFs(ctx context.Context, name, root string, m configmap.Mapper) (fs.Fs, error) {
	return newFs(ctx, name, root, m, fshttp.NewClient(ctx))
}

func newFs(ctx context.Context, name, root string, m configmap.Mapper, client *http.Client) (fs.Fs, error) {
	opt := new(Options)
	if err := configstruct.Set(m, opt); err != nil {
		return nil, err
	}
	if opt.ChunkSize != 4*fs.Mebi && opt.ChunkSize != 16*fs.Mebi && opt.ChunkSize != 32*fs.Mebi {
		return nil, errors.New("chunk_size must be 4Mi, 16Mi or 32Mi")
	}
	_, ts, err := oauthutil.NewClientWithBaseClient(ctx, name, m, oauthConfig, client)
	if err != nil {
		return nil, err
	}
	f := &Fs{
		name: name,
		root: strings.Trim(path.Clean("/"+root), "/"),
		opt:  *opt,
		ts:   ts,
		srv:  rest.NewClient(client).SetRoot(apiURL),
		pacer: fs.NewPacer(ctx, pacer.NewDefault(
			pacer.MinSleep(100*time.Millisecond), pacer.MaxSleep(2*time.Second), pacer.DecayConstant(2))),
	}
	f.srv.SetErrorHandler(errorHandler)
	f.features = (&fs.Features{CanHaveEmptyDirectories: true}).Fill(ctx, f)
	if f.absPath("") != "/" {
		item, err := f.readMetadata(ctx, f.absPath(""))
		if errors.Is(err, fs.ErrorObjectNotFound) {
			return f, nil
		}
		if err != nil {
			return nil, err
		}
		if item.IsDir == 0 {
			f.root = strings.Trim(path.Dir("/"+f.root), "/")
			return f, fs.ErrorIsFile
		}
	}
	return f, nil
}

func errorHandler(resp *http.Response) (err error) {
	var apiErr api.Error
	defer fs.CheckClose(resp.Body, &err)
	if json.NewDecoder(resp.Body).Decode(&apiErr) == nil && apiErr.Number() != 0 {
		return &apiErr
	}
	return fmt.Errorf("baidudrive HTTP error: %s", resp.Status)
}

// Name returns the configured remote name.
func (f *Fs) Name() string { return f.name }

// Root returns the configured root path.
func (f *Fs) Root() string { return f.root }

// String returns a description of the remote.
func (f *Fs) String() string { return "Baidu Netdisk root '" + f.root + "'" }

// Precision returns the resolution of uploaded modification times.
func (f *Fs) Precision() time.Duration { return time.Second }

// Hashes returns no hashes because Baidu Netdisk may obfuscate its cloud MD5 values.
func (f *Fs) Hashes() hash.Set { return hash.Set(hash.None) }

// Features returns the optional operations supported by the remote.
func (f *Fs) Features() *fs.Features { return f.features }

func (f *Fs) absPath(remote string) string {
	return f.opt.Enc.FromStandardPath(path.Join("/", f.opt.RootFolder, f.root, remote))
}

func (f *Fs) shouldRetry(ctx context.Context, resp *http.Response, err error) (bool, error) {
	if fserrors.ContextError(ctx, &err) {
		return false, err
	}
	var apiErr *api.Error
	if errors.As(err, &apiErr) {
		switch apiErr.Number() {
		case -6, 110, 20016, 20017, 31045:
			if expireErr := f.ts.Expire(); expireErr != nil {
				return false, expireErr
			}
			return true, err
		case 111, 20012, 31034:
			return true, err
		}
	}
	return fserrors.ShouldRetry(err) || fserrors.ShouldRetryHTTP(resp, []int{429, 500, 502, 503, 504, 509}), err
}

// request adds query authentication and checks errors in successful HTTP responses.
func (f *Fs) request(ctx context.Context, opts *rest.Opts, result any) (*http.Response, error) {
	token, err := f.ts.Token()
	if err != nil {
		return nil, err
	}
	opts.Parameters.Set("access_token", token.AccessToken)
	var raw json.RawMessage
	resp, err := f.srv.CallJSON(ctx, opts, nil, &raw)
	if err != nil {
		return resp, err
	}
	var apiErr api.Error
	if err = json.Unmarshal(raw, &apiErr); err != nil {
		return resp, err
	}
	// XPan wraps per-file failures in a batch error even for a single path.
	if apiErr.Number() == 12 {
		var batch api.Response
		if json.Unmarshal(raw, &batch) == nil {
			for _, item := range batch.Info {
				if item.Number() != 0 {
					return resp, &item.Error
				}
			}
		}
	}
	if apiErr.Number() != 0 {
		return resp, &apiErr
	}
	return resp, json.Unmarshal(raw, result)
}

func (f *Fs) call(ctx context.Context, endpoint, method string, params, form url.Values, result any) error {
	if params == nil {
		params = url.Values{}
	}
	if method != "" {
		params.Set("method", method)
	}
	opts := rest.Opts{Method: "GET", Path: endpoint, Parameters: params}
	if strings.HasPrefix(endpoint, "https://") || strings.HasPrefix(endpoint, "http://") {
		opts.RootURL, opts.Path = endpoint, ""
	}
	if form != nil {
		opts.Method = "POST"
		opts.ContentType = "application/x-www-form-urlencoded"
	}
	return f.pacer.Call(func() (bool, error) {
		if form != nil {
			opts.Body = strings.NewReader(form.Encode())
		}
		resp, err := f.request(ctx, &opts, result)
		return f.shouldRetry(ctx, resp, err)
	})
}

func isNotFound(err error) bool {
	var apiErr *api.Error
	return errors.As(err, &apiErr) && (apiErr.Number() == -9 || apiErr.Number() == -3 || apiErr.Number() == 31066)
}

func (f *Fs) readMetadata(ctx context.Context, fullPath string) (*api.Item, error) {
	target, err := json.Marshal([]string{fullPath})
	if err != nil {
		return nil, err
	}
	var result api.Response
	err = f.call(ctx, filePath, "filemetas", nil, url.Values{"target": {string(target)}}, &result)
	if isNotFound(err) {
		return nil, fs.ErrorObjectNotFound
	}
	if err != nil {
		return nil, err
	}
	if len(result.Info) == 0 {
		return nil, fs.ErrorObjectNotFound
	}
	item := &result.Info[0]
	if item.Number() != 0 {
		if isNotFound(&item.Error) {
			return nil, fs.ErrorObjectNotFound
		}
		return nil, &item.Error
	}
	return &item.Item, nil
}

func itemTime(item *api.Item) time.Time {
	t := item.LocalMtime
	if t == 0 {
		t = item.ServerMtime
	}
	if t == 0 {
		t = item.Mtime
	}
	return time.Unix(t, 0)
}

// List returns all files and directories immediately below dir.
func (f *Fs) List(ctx context.Context, dir string) (entries fs.DirEntries, err error) {
	params := url.Values{"dir": {f.absPath(dir)}, "limit": {strconv.Itoa(listLimit)}, "order": {"name"}}
	for start := 0; ; start += listLimit {
		params.Set("start", strconv.Itoa(start))
		var result api.Response
		err = f.call(ctx, filePath, "list", params, nil, &result)
		if isNotFound(err) {
			return nil, fs.ErrorDirNotFound
		}
		if err != nil {
			return nil, err
		}
		for _, entry := range result.List {
			if entry.Number() != 0 {
				return nil, &entry.Error
			}
			remote := path.Join(dir, f.opt.Enc.ToStandardName(path.Base(entry.Path)))
			if entry.IsDir != 0 {
				entries = append(entries, fs.NewDir(remote, itemTime(&entry.Item)).SetID(strconv.FormatUint(entry.ID, 10)))
			} else {
				entries = append(entries, &Object{fs: f, remote: remote, item: entry.Item})
			}
		}
		if len(result.List) < listLimit {
			return entries, nil
		}
	}
}

// NewObject finds a file, returning fs.ErrorObjectNotFound or fs.ErrorIsDir as appropriate.
func (f *Fs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	item, err := f.readMetadata(ctx, f.absPath(remote))
	if err != nil {
		return nil, err
	}
	if item.IsDir != 0 {
		return nil, fs.ErrorIsDir
	}
	return &Object{fs: f, remote: remote, item: *item}, nil
}

// Put uploads a file, replacing an existing file with the same path.
func (f *Fs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	o := &Object{fs: f, remote: src.Remote()}
	if err := o.Update(ctx, in, src, options...); err != nil {
		return nil, err
	}
	return o, nil
}

func (f *Fs) mkdir(ctx context.Context, fullPath string) error {
	if fullPath == "/" || fullPath == "/apps" {
		return nil
	}
	item, err := f.readMetadata(ctx, fullPath)
	if err == nil {
		if item.IsDir == 0 {
			return fs.ErrorIsFile
		}
		return nil
	}
	if !errors.Is(err, fs.ErrorObjectNotFound) {
		return err
	}
	if err = f.mkdir(ctx, path.Dir(fullPath)); err != nil {
		return err
	}
	var result api.Response
	err = f.call(ctx, filePath, "create", nil, url.Values{"path": {fullPath}, "isdir": {"1"}, "rtype": {"0"}}, &result)
	var apiErr *api.Error
	if errors.As(err, &apiErr) && (apiErr.Number() == -8 || apiErr.Number() == 31061) {
		item, statErr := f.readMetadata(ctx, fullPath)
		if statErr == nil && item.IsDir != 0 {
			return nil
		}
	}
	return err
}

// Mkdir creates dir and its parents, succeeding if dir already exists.
func (f *Fs) Mkdir(ctx context.Context, dir string) error {
	return f.mkdir(ctx, f.absPath(dir))
}

func (f *Fs) fileManager(ctx context.Context, operation string, files any) error {
	fileList, err := json.Marshal(files)
	if err != nil {
		return err
	}
	var result api.Response
	form := url.Values{"async": {"0"}, "filelist": {string(fileList)}}
	if operation != "delete" {
		form.Set("ondup", "overwrite")
	}
	err = f.call(ctx, filePath, "filemanager", url.Values{"opera": {operation}}, form, &result)
	if err != nil {
		return err
	}
	if result.TaskID != 0 {
		return errors.New("baidudrive returned an asynchronous task despite async=0")
	}
	if len(result.Info) != 1 {
		return fmt.Errorf("baidudrive returned %d file management results, want 1", len(result.Info))
	}
	for _, item := range result.Info {
		if item.Number() != 0 {
			return &item.Error
		}
	}
	return nil
}

func (f *Fs) removeDir(ctx context.Context, dir string, checkEmpty bool) error {
	item, err := f.readMetadata(ctx, f.absPath(dir))
	if errors.Is(err, fs.ErrorObjectNotFound) {
		return fs.ErrorDirNotFound
	}
	if err != nil {
		return err
	}
	if item.IsDir == 0 {
		return fs.ErrorIsFile
	}
	if checkEmpty {
		entries, err := f.List(ctx, dir)
		if err != nil {
			return err
		}
		if len(entries) != 0 {
			return fs.ErrorDirectoryNotEmpty
		}
	}
	if f.absPath(dir) == "/" {
		return errors.New("can't delete the Baidu Netdisk root")
	}
	return f.fileManager(ctx, "delete", []string{f.absPath(dir)})
}

// Rmdir removes an empty directory, returning fs.ErrorDirectoryNotEmpty otherwise.
func (f *Fs) Rmdir(ctx context.Context, dir string) error { return f.removeDir(ctx, dir, true) }

// Purge removes a directory and all its contents.
func (f *Fs) Purge(ctx context.Context, dir string) error { return f.removeDir(ctx, dir, false) }

func (f *Fs) copyOrMove(ctx context.Context, src fs.Object, remote, operation string) (fs.Object, error) {
	source, ok := src.(*Object)
	if !ok {
		if operation == "copy" {
			return nil, fs.ErrorCantCopy
		}
		return nil, fs.ErrorCantMove
	}
	dest := f.absPath(remote)
	if err := f.mkdir(ctx, path.Dir(dest)); err != nil {
		return nil, err
	}
	files := []map[string]string{{"path": source.fs.absPath(source.remote), "dest": path.Dir(dest), "newname": path.Base(dest)}}
	if err := f.fileManager(ctx, operation, files); err != nil {
		return nil, err
	}
	return f.NewObject(ctx, remote)
}

// Copy copies a file within the same account using a server-side operation.
func (f *Fs) Copy(ctx context.Context, src fs.Object, remote string) (fs.Object, error) {
	return f.copyOrMove(ctx, src, remote, "copy")
}

// Move moves a file within the same account using a server-side operation.
func (f *Fs) Move(ctx context.Context, src fs.Object, remote string) (fs.Object, error) {
	return f.copyOrMove(ctx, src, remote, "move")
}

// About returns the account's total, used and available capacity.
func (f *Fs) About(ctx context.Context) (*fs.Usage, error) {
	var result api.Response
	if err := f.call(ctx, "/api/quota", "", nil, nil, &result); err != nil {
		return nil, err
	}
	return &fs.Usage{
		Total: fs.NewUsageValue(result.Total),
		Used:  fs.NewUsageValue(result.Used),
		Free:  fs.NewUsageValue(max(0, result.Total-result.Used)),
	}, nil
}

// Fs returns the remote containing this object.
func (o *Object) Fs() fs.Info { return o.fs }

// Remote returns the path relative to the remote root.
func (o *Object) Remote() string { return o.remote }

// String returns the object's relative path.
func (o *Object) String() string {
	if o == nil {
		return "<nil>"
	}
	return o.remote
}

// Size returns the file size in bytes.
func (o *Object) Size() int64 { return o.item.Size }

// ModTime returns the uploaded modification time, falling back to server time.
func (o *Object) ModTime(ctx context.Context) time.Time { return itemTime(&o.item) }

// SetModTime returns fs.ErrorCantSetModTime because existing timestamps are immutable.
func (o *Object) SetModTime(ctx context.Context, modTime time.Time) error {
	return fs.ErrorCantSetModTime
}

// Storable reports whether this object represents a file.
func (o *Object) Storable() bool { return true }

// Hash returns hash.ErrUnsupported because cloud checksums may be obfuscated.
func (o *Object) Hash(ctx context.Context, ty hash.Type) (string, error) {
	return "", hash.ErrUnsupported
}

// ID returns the persistent file identifier.
func (o *Object) ID() string { return strconv.FormatUint(o.item.ID, 10) }

// Open downloads the file, honoring seek and range options.
func (o *Object) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	var result api.Response
	params := url.Values{"fsids": {"[" + o.ID() + "]"}, "dlink": {"1"}}
	if err := o.fs.call(ctx, "/rest/2.0/xpan/multimedia", "filemetas", params, nil, &result); err != nil {
		return nil, err
	}
	if len(result.List) != 1 {
		return nil, fs.ErrorObjectNotFound
	}
	item := result.List[0]
	if item.Number() != 0 {
		return nil, &item.Error
	}
	if item.Dlink == "" {
		return nil, errors.New("baidudrive returned no download URL")
	}
	fs.FixRangeOption(options, o.Size())
	var resp *http.Response
	err := o.fs.pacer.Call(func() (bool, error) {
		token, err := o.fs.ts.Token()
		if err != nil {
			return false, err
		}
		separator := "?"
		if strings.Contains(item.Dlink, "?") {
			separator = "&"
		}
		opts := rest.Opts{
			Method: "GET", RootURL: item.Dlink + separator + "access_token=" + url.QueryEscape(token.AccessToken),
			Options: options, ExtraHeaders: map[string]string{"User-Agent": "pan.baidu.com"},
		}
		resp, err = o.fs.srv.Call(ctx, &opts)
		if err == nil {
			err = rest.CheckContentRange(resp, options, o.Size())
			if err == nil && resp.StatusCode == http.StatusOK && resp.ContentLength >= 0 && resp.ContentLength != o.Size() {
				err = fmt.Errorf("download size %d does not match file size %d", resp.ContentLength, o.Size())
			}
			if err != nil {
				_ = resp.Body.Close()
			}
		}
		return o.fs.shouldRetry(ctx, resp, err)
	})
	if err != nil {
		return nil, err
	}
	return resp.Body, nil
}

// Update replaces the file using a precreate, part upload and create sequence.
func (o *Object) Update(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (err error) {
	size := src.Size()
	if size == 0 {
		return fs.ErrorCantUploadEmptyFiles
	}
	if size < 0 {
		return errors.New("baidudrive requires a known upload size")
	}
	partSize := int64(o.fs.opt.ChunkSize)
	if size > 1024*partSize {
		return errors.New("upload exceeds 1024 parts; increase chunk_size if your membership permits")
	}
	cacheDir := filepath.Join(config.GetCacheDir(), "baidudrive")
	if err = os.MkdirAll(cacheDir, 0700); err != nil {
		return err
	}
	cache, err := os.CreateTemp(cacheDir, "upload-")
	if err != nil {
		return err
	}
	defer func() {
		fs.CheckClose(cache, &err)
		if removeErr := os.Remove(cache.Name()); removeErr != nil {
			fs.Errorf(o, "Failed to remove upload cache: %v", removeErr)
		}
	}()
	in, wrap := accounting.UnWrap(in)
	in = readers.NewContextReader(ctx, in)
	blocks := make([]string, 0, (size+partSize-1)/partSize)
	for remaining := size; remaining > 0; {
		count := min(remaining, partSize)
		hasher := md5.New()
		if _, err = io.CopyN(io.MultiWriter(cache, hasher), in, count); err != nil {
			return fmt.Errorf("cache upload: %w", err)
		}
		blocks = append(blocks, fmt.Sprintf("%x", hasher.Sum(nil)))
		remaining -= count
	}
	if n, readErr := io.ReadFull(in, make([]byte, 1)); n != 0 {
		return errors.New("source is larger than the declared upload size")
	} else if readErr != io.EOF {
		return fmt.Errorf("read source: %w", readErr)
	}
	fullPath := o.fs.absPath(o.remote)
	if err = o.fs.mkdir(ctx, path.Dir(fullPath)); err != nil {
		return err
	}
	blockList, err := json.Marshal(blocks)
	if err != nil {
		return err
	}
	mtime := strconv.FormatInt(src.ModTime(ctx).Unix(), 10)
	form := url.Values{
		"path": {fullPath}, "size": {strconv.FormatInt(size, 10)}, "isdir": {"0"},
		"rtype": {"3"}, "block_list": {string(blockList)}, "local_mtime": {mtime}, "local_ctime": {mtime},
		"autoinit": {"1"},
	}
	var pre api.Response
	if err = o.fs.call(ctx, filePath, "precreate", nil, form, &pre); err != nil {
		return err
	}
	if pre.ReturnType == 2 {
		item, err := o.fs.readMetadata(ctx, fullPath)
		if err == nil {
			o.item = *item
		}
		return err
	}
	if pre.UploadID == "" {
		return errors.New("baidudrive returned no upload ID")
	}
	var location api.Response
	params := url.Values{"path": {fullPath}, "uploadid": {pre.UploadID}, "appid": {"250528"}, "upload_version": {"2.0"}}
	if err = o.fs.call(ctx, pcsURL+"/rest/2.0/pcs/file", "locateupload", params, nil, &location); err != nil {
		return err
	}
	var uploadURL string
	for _, server := range location.Servers {
		u, parseErr := url.Parse(server.Server)
		if parseErr == nil && u.Scheme == "https" && u.Host != "" {
			uploadURL = strings.TrimRight(server.Server, "/") + "/rest/2.0/pcs/superfile2"
			break
		}
	}
	if uploadURL == "" {
		return errors.New("baidudrive returned no HTTPS upload servers")
	}
	// An empty part list means that part zero must still be uploaded.
	if len(pre.BlockList) == 0 {
		pre.BlockList = []int{0}
	}
	for _, part := range pre.BlockList {
		if part < 0 || part >= len(blocks) {
			return fmt.Errorf("baidudrive requested invalid upload part %d", part)
		}
		params := url.Values{"method": {"upload"}, "type": {"tmpfile"}, "path": {fullPath}, "uploadid": {pre.UploadID}, "partseq": {strconv.Itoa(part)}}
		err = o.fs.pacer.Call(func() (bool, error) {
			length := min(partSize, size-int64(part)*partSize)
			opts := rest.Opts{
				Method: "POST", RootURL: uploadURL, Parameters: params, Options: options,
				Body: wrap(io.NewSectionReader(cache, int64(part)*partSize, length)), ContentLength: &length,
				MultipartContentName: "file", MultipartFileName: path.Base(fullPath),
			}
			var result api.Response
			resp, err := o.fs.request(ctx, &opts, &result)
			if err == nil && result.MD5 != blocks[part] {
				return true, errors.New("uploaded part MD5 does not match")
			}
			return o.fs.shouldRetry(ctx, resp, err)
		})
		if err != nil {
			return err
		}
	}
	form.Del("autoinit")
	form.Set("uploadid", pre.UploadID)
	var result api.Response
	if err = o.fs.call(ctx, filePath, "create", nil, form, &result); err != nil {
		return err
	}
	o.item = result.Item
	o.item.LocalMtime = src.ModTime(ctx).Unix()
	return nil
}

// Remove deletes the file, moving it to Baidu Netdisk's recycle bin.
func (o *Object) Remove(ctx context.Context) error {
	err := o.fs.fileManager(ctx, "delete", []string{o.fs.absPath(o.remote)})
	if isNotFound(err) {
		return fs.ErrorObjectNotFound
	}
	return err
}

var (
	_ fs.Fs      = (*Fs)(nil)
	_ fs.Purger  = (*Fs)(nil)
	_ fs.Copier  = (*Fs)(nil)
	_ fs.Mover   = (*Fs)(nil)
	_ fs.Abouter = (*Fs)(nil)
	_ fs.Object  = (*Object)(nil)
	_ fs.IDer    = (*Object)(nil)
)
