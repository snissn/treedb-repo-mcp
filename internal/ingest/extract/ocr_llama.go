package extract

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/buger/jsonparser"

	"github.com/snissn/treedb-repo-mcp/internal/jsoncodec"
	"github.com/snissn/treedb-repo-mcp/internal/localembed"
)

const (
	// LightOnOCRVerbatimPrompt is the verbatim page-transcription prompt used
	// with LightOnOCR-3-0.8B on managed llama-server (with thinking disabled).
	LightOnOCRVerbatimPrompt = "Transcribe all text, tables (HTML or Markdown), and mathematical equations (LaTeX) from this page verbatim. Output ONLY the exact page transcription, never summarize or describe the page."

	defaultLlamaOCRMaxRespBytes = 16 << 20 // 16 MiB
)

// LlamaPageOCR implements PageOCR by calling loopback POST /v1/chat/completions
// on a managed LightOnOCR-3-0.8B llama-server instance (or an injected test
// endpoint). Construction is zero-cost and NEVER wakes llama-server; the server
// is only started lazily on the first OCRPage call.
type LlamaPageOCR struct {
	EndpointURL string              // optional explicit base URL (e.g. httptest.Server)
	Manager     *localembed.Manager // optional manager override (defaults to DefaultManager lazily)
	Spec        localembed.Spec     // optional spec override (defaults to DefaultLightOnOCRSpec)
	Timeout     time.Duration       // per-page request timeout (default 60s)
	HTTPClient  *http.Client        // optional HTTP client override
	Prompt      string              // optional prompt override (default LightOnOCRVerbatimPrompt)
}

// Name returns the PageOCR backend identifier.
func (o *LlamaPageOCR) Name() string {
	return "lightonocr-llama"
}

// Version returns the pinned model/backend version fingerprint.
func (o *LlamaPageOCR) Version() string {
	if o != nil {
		if p := strings.TrimSpace(o.Spec.Preset); p != "" && p != localembed.LightOnOCR3Preset {
			return p
		}
	}
	return localembed.LightOnOCR3Version
}

func (o *LlamaPageOCR) effectiveSpec() localembed.Spec {
	if o == nil || (strings.TrimSpace(o.Spec.Model) == "" && strings.TrimSpace(o.Spec.ArtifactFile) == "") {
		return localembed.DefaultLightOnOCRSpec("")
	}
	spec := o.Spec
	if strings.TrimSpace(spec.ServerMode) == "" {
		spec.ServerMode = localembed.ServerModeChat
	}
	if spec.IdleTTL <= 0 {
		spec.IdleTTL = localembed.DefaultIdleTTL
	}
	return spec
}

func (o *LlamaPageOCR) effectiveTimeout() time.Duration {
	if o != nil && o.Timeout > 0 {
		return o.Timeout
	}
	return DefaultOCRTimeout
}

func (o *LlamaPageOCR) effectivePrompt() string {
	if o != nil && strings.TrimSpace(o.Prompt) != "" {
		return o.Prompt
	}
	return LightOnOCRVerbatimPrompt
}

func (o *LlamaPageOCR) effectiveHTTPClient() *http.Client {
	if o != nil && o.HTTPClient != nil {
		return o.HTTPClient
	}
	return http.DefaultClient
}

// OCRPage reads imagePath (PNG), encodes it as a base64 data URL, and invokes
// POST /v1/chat/completions with temperature=0 and the verbatim prompt.
func (o *LlamaPageOCR) OCRPage(ctx context.Context, imagePath string, pageNum int) (string, error) {
	if o == nil {
		return "", fmt.Errorf("%w: nil LlamaPageOCR", ErrOCRTransient)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	imgPath := strings.TrimSpace(imagePath)
	if imgPath == "" {
		return "", fmt.Errorf("%w: page %d: empty image path", ErrOCRTransient, pageNum)
	}
	rawPNG, err := readBoundedOCRImage(imgPath)
	if err != nil {
		return "", fmt.Errorf("%w: page %d: %v", ErrOCRTransient, pageNum, err)
	}

	spec := o.effectiveSpec()
	modelName := strings.TrimSpace(spec.Model)
	if modelName == "" {
		modelName = localembed.LightOnOCR3Model
	}
	dataURL := "data:image/png;base64," + base64.StdEncoding.EncodeToString(rawPNG)

	payload := map[string]any{
		"model":       modelName,
		"temperature": 0,
		"messages": []map[string]any{
			{
				"role": "user",
				"content": []map[string]any{
					{
						"type": "image_url",
						"image_url": map[string]any{
							"url": dataURL,
						},
					},
					{
						"type": "text",
						"text": o.effectivePrompt(),
					},
				},
			},
		},
	}
	reqBody, err := jsoncodec.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("%w: page %d: encode chat request: %v", ErrOCRTransient, pageNum, err)
	}

	var text string
	callEndpoint := func(baseURL string) error {
		endpoint := strings.TrimRight(strings.TrimSpace(baseURL), "/")
		if !strings.HasSuffix(endpoint, "/v1/chat/completions") {
			endpoint += "/v1/chat/completions"
		}
		// Enforce per-page inference timeout strictly around the loopback HTTP
		// request so one-time lazy model downloads and llama-server boot are
		// governed by the parent context rather than a 60s per-page timeout.
		reqCtx, cancel := context.WithTimeout(ctx, o.effectiveTimeout())
		defer cancel()

		req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, bytes.NewReader(reqBody))
		if err != nil {
			return fmt.Errorf("%w: page %d: build request: %v", ErrOCRTransient, pageNum, err)
		}
		req.Header.Set("Content-Type", "application/json")

		resp, err := o.effectiveHTTPClient().Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("%w: page %d: POST %s: %v", ErrOCRTransient, pageNum, endpoint, err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
			return fmt.Errorf("%w: page %d: HTTP %d from /v1/chat/completions: %s", ErrOCRTransient, pageNum, resp.StatusCode, strings.TrimSpace(string(errBody)))
		}
		respRaw, err := jsoncodec.ReadAllAndTrim(resp.Body, defaultLlamaOCRMaxRespBytes+1)
		if err != nil {
			return fmt.Errorf("%w: page %d: read response: %v", ErrOCRTransient, pageNum, err)
		}
		if len(respRaw) > defaultLlamaOCRMaxRespBytes {
			return fmt.Errorf("%w: page %d: /v1/chat/completions response exceeded %d-byte limit", ErrOCRTransient, pageNum, defaultLlamaOCRMaxRespBytes)
		}
		decoded, decErr := decodeChatCompletionContent(respRaw)
		if decErr != nil {
			return fmt.Errorf("%w: page %d: decode response: %v", ErrOCRTransient, pageNum, decErr)
		}
		decoded = strings.TrimSpace(decoded)
		if decoded == "" {
			return fmt.Errorf("%w: page %d: empty transcription from /v1/chat/completions", ErrOCRTransient, pageNum)
		}
		text = decoded
		return nil
	}

	if ep := strings.TrimSpace(o.EndpointURL); ep != "" {
		if err := callEndpoint(ep); err != nil {
			return "", err
		}
		return text, nil
	}

	mgr := o.Manager
	if mgr == nil {
		mgr = localembed.DefaultManager()
	}
	if err := mgr.WithEndpoint(ctx, spec, callEndpoint); err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		if errors.Is(err, ErrOCRTransient) {
			return "", err
		}
		return "", fmt.Errorf("%w: page %d: %v", ErrOCRTransient, pageNum, err)
	}
	return text, nil
}

// decodeChatCompletionContent extracts choices[0].message.content from an
// OpenAI-compatible /v1/chat/completions JSON payload using buger/jsonparser.
func decodeChatCompletionContent(raw []byte) (string, error) {
	var content string
	var foundChoice bool
	var scratch []byte

	err := jsoncodec.DecodeObjectStrict(raw, func(key, val []byte, dt jsonparser.ValueType) error {
		if string(key) != "choices" {
			return nil
		}
		if dt == jsonparser.Null {
			return nil
		}
		if dt != jsonparser.Array {
			return fmt.Errorf("expected choices array, got %s", dt)
		}
		return jsoncodec.DecodeArray(val, func(elem []byte, edt jsonparser.ValueType) error {
			if foundChoice {
				return nil
			}
			if edt != jsonparser.Object {
				return fmt.Errorf("expected choice object, got %s", edt)
			}
			return jsoncodec.DecodeObject(elem, func(ck, cv []byte, cdt jsonparser.ValueType) error {
				if string(ck) != "message" || cdt != jsonparser.Object {
					return nil
				}
				return jsoncodec.DecodeObject(cv, func(mk, mv []byte, mdt jsonparser.ValueType) error {
					if string(mk) != "content" {
						return nil
					}
					switch mdt {
					case jsonparser.String:
						s, sErr := jsoncodec.String(mv, mdt, &scratch)
						if sErr != nil {
							return sErr
						}
						content = s
						foundChoice = true
					case jsonparser.Array:
						var parts []string
						if aErr := jsoncodec.DecodeArray(mv, func(pe []byte, pdt jsonparser.ValueType) error {
							if pdt == jsonparser.String {
								s, sErr := jsoncodec.String(pe, pdt, &scratch)
								if sErr != nil {
									return sErr
								}
								if s != "" {
									parts = append(parts, s)
								}
								return nil
							}
							if pdt != jsonparser.Object {
								return nil
							}
							var partText string
							if pErr := jsoncodec.DecodeObject(pe, func(pk, pv []byte, pvdt jsonparser.ValueType) error {
								if string(pk) == "text" && pvdt == jsonparser.String {
									var tErr error
									partText, tErr = jsoncodec.String(pv, pvdt, &scratch)
									return tErr
								}
								return nil
							}); pErr != nil {
								return pErr
							}
							if partText != "" {
								parts = append(parts, partText)
							}
							return nil
						}); aErr != nil {
							return aErr
						}
						content = strings.Join(parts, "\n")
						foundChoice = true
					case jsonparser.Null:
						foundChoice = true
					default:
						return fmt.Errorf("unexpected message.content type %s", mdt)
					}
					return nil
				})
			})
		})
	})
	if err != nil {
		return "", err
	}
	if !foundChoice {
		return "", fmt.Errorf("response missing choices[0].message.content")
	}
	return content, nil
}
