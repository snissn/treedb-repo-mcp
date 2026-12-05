package contracts

import (
	"reflect"
	"testing"

	"github.com/snissn/treedb-repo-mcp/internal/ingest/symbols"
)

func TestNormalizeHTTPPath(t *testing.T) {
	tests := []struct {
		name       string
		raw        string
		wantPath   string
		wantParams []string
	}{
		{
			name:       "express colon param",
			raw:        "/api/users/:id",
			wantPath:   "/api/users/{param}",
			wantParams: []string{"id"},
		},
		{
			name:       "fastapi brace params",
			raw:        "/v1/orgs/{org_id}/members/{member_id}",
			wantPath:   "/v1/orgs/{param}/members/{param}",
			wantParams: []string{"org_id", "member_id"},
		},
		{
			name:       "flask converter param",
			raw:        "/orders/<int:order_id>/items/<slug:sku>",
			wantPath:   "/orders/{param}/items/{param}",
			wantParams: []string{"order_id", "sku"},
		},
		{
			name:       "js template literal with base url and query string",
			raw:        "`${API_URL}/api//users/${user.id}?expand=roles&active=true#top`",
			wantPath:   "/api/users/{param}",
			wantParams: []string{"id"},
		},
		{
			name:       "full https url with query string and trailing slash",
			raw:        "https://billing.internal:8443/v1/invoices/${encodeURIComponent(invoiceId)}/?format=pdf",
			wantPath:   "/v1/invoices/{param}",
			wantParams: []string{"invoiceId"},
		},
		{
			name:       "python f-string base url",
			raw:        "{base_url}/v2/projects/{project_id}/runs",
			wantPath:   "/v2/projects/{param}/runs",
			wantParams: []string{"project_id"},
		},
		{
			name:       "root single param provider route preserved",
			raw:        "/{id}",
			wantPath:   "/{param}",
			wantParams: []string{"id"},
		},
		{
			name:       "go 1.22 wildcard param",
			raw:        "/files/{path...}",
			wantPath:   "/files/{param}",
			wantParams: []string{"path"},
		},
		{
			name:     "root path",
			raw:      "/",
			wantPath: "/",
		},
		{
			name:     "duplicate slashes collapsed",
			raw:      "//v1///health///",
			wantPath: "/v1/health",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotPath, gotParams := NormalizeHTTPPath(tc.raw)
			if gotPath != tc.wantPath {
				t.Fatalf("NormalizeHTTPPath(%q) path = %q, want %q", tc.raw, gotPath, tc.wantPath)
			}
			if !reflect.DeepEqual(gotParams, tc.wantParams) {
				t.Fatalf("NormalizeHTTPPath(%q) params = %#v, want %#v", tc.raw, gotParams, tc.wantParams)
			}
		})
	}
}

func TestExtractHTTP_GoProvidersAndConsumers(t *testing.T) {
	src := []byte(`package server

import "net/http"

func registerRoutes(mux *http.ServeMux, r *Router, h *Handler) {
	mux.HandleFunc("GET /v1/users/{id}", h.GetUser)
	mux.HandleFunc("/v1/health", healthCheck)
	mux.Handle("/v1/tools/", toolsHandler)
	r.POST("/v1/orders/:orderID", createOrder)
	r.Delete("/v1/orders/:orderID", deleteOrder)
}

func callUpstream() {
	_, _ = http.Get("https://inventory.svc/v1/items")
	_, _ = http.Post("https://billing.svc/v1/charges", "application/json", nil)
	_, _ = http.NewRequest("PATCH", "https://users.svc/v1/users/profile?v=1", nil)
	_, _ = http.NewRequestWithContext(ctx, http.MethodDelete, "https://orders.svc/v1/orders/:id", nil)
}

func healthCheck(w http.ResponseWriter, r *http.Request) {}
func createOrder() {}
`)

	syms := []symbols.Symbol{
		{Name: "registerRoutes", QualifiedName: "registerRoutes", Kind: "func", StartLine: 5, EndLine: 11},
		{Name: "callUpstream", QualifiedName: "callUpstream", Kind: "func", StartLine: 13, EndLine: 18},
		{Name: "healthCheck", QualifiedName: "healthCheck", Kind: "func", StartLine: 20, EndLine: 20},
		{Name: "createOrder", QualifiedName: "createOrder", Kind: "func", StartLine: 21, EndLine: 21},
	}

	got := ExtractHTTP("go", "cmd/server/routes.go", src, syms)

	byIDRole := make(map[string]HTTPContract, len(got))
	for _, c := range got {
		key := string(c.Role) + "|" + c.ContractID
		byIDRole[key] = c
	}

	// Providers
	if c, ok := byIDRole["provider|http::GET::/v1/users/{param}"]; !ok {
		t.Fatalf("missing Go 1.22 GET /v1/users/{param}; got %+v", got)
	} else {
		if c.Framework != "net/http" || c.HandlerName != "h.GetUser" || c.SymbolName != "h.GetUser" || c.Confidence < 0.9 {
			t.Fatalf("unexpected Go 1.22 contract: %+v", c)
		}
	}

	if c, ok := byIDRole["provider|http::ANY::/v1/health"]; !ok {
		t.Fatalf("missing legacy HandleFunc ANY /v1/health; got %+v", got)
	} else if c.SymbolName != "healthCheck" {
		t.Fatalf("expected resolved handler symbol healthCheck, got %+v", c)
	}

	if c, ok := byIDRole["provider|http::ANY::/v1/tools"]; !ok {
		t.Fatalf("missing net/http subtree Handle /v1/tools; got %+v", got)
	} else if !c.Subtree {
		t.Fatalf("expected Subtree=true for trailing-slash net/http Handle, got %+v", c)
	}

	if c, ok := byIDRole["provider|http::POST::/v1/orders/{param}"]; !ok {
		t.Fatalf("missing Gin/Echo/Chi POST /v1/orders/{param}; got %+v", got)
	} else if c.SymbolName != "createOrder" {
		t.Fatalf("expected symbol createOrder, got %+v", c)
	}

	if _, ok := byIDRole["provider|http::DELETE::/v1/orders/{param}"]; !ok {
		t.Fatalf("missing Chi Delete /v1/orders/{param}; got %+v", got)
	}

	// Consumers
	for _, want := range []string{
		"consumer|http::GET::/v1/items",
		"consumer|http::POST::/v1/charges",
		"consumer|http::PATCH::/v1/users/profile",
		"consumer|http::DELETE::/v1/orders/{param}",
	} {
		c, ok := byIDRole[want]
		if !ok {
			t.Fatalf("missing Go consumer %s; got %+v", want, got)
		}
		if c.SymbolName != "callUpstream" {
			t.Fatalf("expected enclosing symbol callUpstream for %s, got %q", want, c.SymbolName)
		}
	}
}

func TestExtractHTTP_TypeScriptAndJavaScript(t *testing.T) {
	src := []byte(`
export function setupRoutes(app, router, fastify) {
  app.get('/api/users/:id', getUser);
  router.del('/api/users/:id', removeUser);
  fastify.post('/api/sessions', createSession);
}

export async function loadDashboard(userId: string) {
  await fetch(` + "`${API_URL}/api/users/${userId}`" + `);
  await fetch('/api/sessions', { method: 'POST', body: '{}' });
  await axios.delete<void>(` + "`/api/users/${userId}`" + `);
  await fetch('/static/logo.png');
}
`)
	syms := []symbols.Symbol{
		{Name: "setupRoutes", QualifiedName: "setupRoutes", Kind: "func", StartLine: 2, EndLine: 6},
		{Name: "loadDashboard", QualifiedName: "loadDashboard", Kind: "func", StartLine: 8, EndLine: 13},
	}

	got := ExtractHTTP("typescript", "web/src/api.ts", src, syms)
	byIDRole := make(map[string]HTTPContract, len(got))
	for _, c := range got {
		byIDRole[string(c.Role)+"|"+c.ContractID] = c
	}

	if c, ok := byIDRole["provider|http::GET::/api/users/{param}"]; !ok || c.Framework != "express" || c.HandlerName != "getUser" {
		t.Fatalf("unexpected express provider: %+v (all=%+v)", c, got)
	}
	if c, ok := byIDRole["provider|http::DELETE::/api/users/{param}"]; !ok || c.Framework != "koa" {
		t.Fatalf("unexpected koa provider: %+v", c)
	}
	if c, ok := byIDRole["provider|http::POST::/api/sessions"]; !ok || c.Framework != "fastify" {
		t.Fatalf("unexpected fastify provider: %+v", c)
	}

	// Explicit-method fetch('/api/sessions', { method: 'POST' }) must NOT also emit a duplicate GET fetch.
	if _, dup := byIDRole["consumer|http::GET::/api/sessions"]; dup {
		t.Fatalf("unexpected fallback GET fetch emitted alongside explicit POST fetch: %+v", got)
	}
	if c, ok := byIDRole["consumer|http::POST::/api/sessions"]; !ok || c.Framework != "fetch" || c.Confidence < 0.85 || c.SymbolName != "loadDashboard" {
		t.Fatalf("unexpected explicit POST fetch consumer: %+v", c)
	}
	if c, ok := byIDRole["consumer|http::GET::/api/users/{param}"]; !ok || c.Framework != "fetch" {
		t.Fatalf("unexpected default GET fetch consumer: %+v", c)
	}
	if c, ok := byIDRole["consumer|http::DELETE::/api/users/{param}"]; !ok || c.Framework != "axios" {
		t.Fatalf("unexpected axios consumer: %+v", c)
	}
	// Static asset fetch must be ignored.
	if _, bad := byIDRole["consumer|http::GET::/static/logo.png"]; bad {
		t.Fatalf("static asset fetch should have been filtered out")
	}
}

func TestExtractHTTP_PythonProvidersAndConsumers(t *testing.T) {
	src := []byte(`
@app.get("/users/{user_id}")
async def get_user(user_id: int):
    return {"id": user_id}

@bp.route("/orders/<int:order_id>", methods=["GET", "POST"])
def handle_order(order_id):
    return {}

def sync_billing(order_id):
    requests.post(f"https://billing.svc/orders/{order_id}")
    httpx.get(f"{base_url}/users/{order_id}?full=1")
`)
	syms := []symbols.Symbol{
		{Name: "get_user", QualifiedName: "get_user", Kind: "func", StartLine: 3, EndLine: 4},
		{Name: "handle_order", QualifiedName: "handle_order", Kind: "func", StartLine: 7, EndLine: 8},
		{Name: "sync_billing", QualifiedName: "sync_billing", Kind: "func", StartLine: 10, EndLine: 12},
	}

	got := ExtractHTTP("python", "services/api.py", src, syms)
	byIDRole := make(map[string]HTTPContract, len(got))
	for _, c := range got {
		byIDRole[string(c.Role)+"|"+c.ContractID] = c
	}

	if c, ok := byIDRole["provider|http::GET::/users/{param}"]; !ok || c.SymbolName != "get_user" {
		t.Fatalf("unexpected FastAPI provider: %+v (all=%+v)", c, got)
	}
	if c, ok := byIDRole["provider|http::GET::/orders/{param}"]; !ok || c.SymbolName != "handle_order" || c.Framework != "flask" {
		t.Fatalf("unexpected Flask GET provider: %+v", c)
	}
	if c, ok := byIDRole["provider|http::POST::/orders/{param}"]; !ok || c.SymbolName != "handle_order" || c.Framework != "flask" {
		t.Fatalf("unexpected Flask POST provider: %+v", c)
	}
	if c, ok := byIDRole["consumer|http::POST::/orders/{param}"]; !ok || c.Framework != "requests" || c.SymbolName != "sync_billing" {
		t.Fatalf("unexpected requests consumer: %+v", c)
	}
	if c, ok := byIDRole["consumer|http::GET::/users/{param}"]; !ok || c.Framework != "httpx" || c.SymbolName != "sync_billing" {
		t.Fatalf("unexpected httpx consumer: %+v", c)
	}
}
