package main

import (
	"fmt"
	"html"
	"net/http"
	"strings"
)

// The small pages around the journey view: sign in, no access, signed out.
// They share the view's look: its mark, a short route and one action.

// providerName names the sign-in provider on the button, where it is known.
func providerName(issuer string) string {
	if strings.Contains(issuer, "accounts.google.com") {
		return "Google"
	}
	return ""
}

// shell wraps a small page's body in Hopwake's look, light or dark with
// the system.
func shell(body string) string {
	return `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Hopwake</title>
<link rel="icon" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 32 32'%3E%3Crect width='32' height='32' rx='8' fill='%230f766e'/%3E%3Cpath d='M6 18c3.3-6.5 6.7-6.5 10 0s6.7 6.5 10 0' fill='none' stroke='white' stroke-width='2.6' stroke-linecap='round'/%3E%3C/svg%3E">
<style>
:root{--bg:#fbfbfa;--panel:#fff;--ink:#17181c;--soft:#4f5361;--quiet:#646875;--line:#e8e8ec;--brand:#0f766e;--break:#c2570c;--ch:#2f6fdb}
[data-theme=dark]{--bg:#0e0f11;--panel:#16171a;--ink:#ececf1;--soft:#b4b6c2;--quiet:#9b9ba8;--line:#26272d;--brand:#2dd4bf;--break:#f08a4b;--ch:#6ea1ff}
*{box-sizing:border-box}body{margin:0;min-height:100vh;display:flex;align-items:center;justify-content:center;padding:24px 16px;background:var(--bg);color:var(--ink);font:15px/1.55 Inter,system-ui,sans-serif;-webkit-font-smoothing:antialiased}
main{width:100%;max-width:420px}h1{margin:28px 0 8px;font-size:24px;line-height:1.25;font-weight:600;letter-spacing:-.3px}p{margin:0 0 12px;color:var(--soft)}
.brand{display:flex;align-items:center;gap:10px;font-weight:600;font-size:16px}a{color:var(--brand)}
.go{display:inline-flex;align-items:center;justify-content:center;height:44px;padding:0 20px;margin-top:16px;border-radius:10px;border:0;background:var(--ink);color:var(--bg);font:500 15px Inter,system-ui,sans-serif;text-decoration:none;cursor:pointer}
.plain{background:none;border:1px solid var(--line);color:var(--ink)}
.theme{margin-left:auto;width:38px;height:38px;border:1px solid var(--line);border-radius:10px;background:var(--panel);color:var(--ink);display:flex;align-items:center;justify-content:center;cursor:pointer}.mono{font-family:'JetBrains Mono',ui-monospace,Menlo,monospace;font-size:13px}
</style>
<script>` + themeScript + `</script></head><body><main>
<div class="brand"><svg width="24" height="24" viewBox="0 0 24 24" fill="none" stroke="var(--brand)" stroke-width="2" stroke-linecap="round" aria-hidden="true"><path d="M3 13c3-6 6-6 9 0s6 6 9 0"/><circle cx="3" cy="13" r="1.8" fill="var(--brand)" stroke="none"/><circle cx="21" cy="13" r="1.8" fill="var(--brand)" stroke="none"/></svg>Hopwake
<button class="theme" id="themeBtn" type="button" aria-label="Switch light and dark"><svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M21 12.8A9 9 0 1 1 11.2 3a7 7 0 0 0 9.8 9.8z"/></svg></button></div>
<svg viewBox="0 0 400 40" width="100%" height="40" style="margin-top:28px;display:block" aria-hidden="true">
<line x1="10" y1="20" x2="230" y2="20" stroke="var(--ch)" stroke-width="2"/><line x1="230" y1="20" x2="300" y2="20" stroke="var(--break)" stroke-width="2" stroke-dasharray="5 4"/><line x1="300" y1="20" x2="390" y2="20" stroke="var(--line)" stroke-width="2"/>
<circle cx="10" cy="20" r="6" fill="var(--ink)"/><circle cx="85" cy="20" r="6" fill="var(--ink)"/><circle cx="160" cy="20" r="6" fill="var(--ink)"/><circle cx="230" cy="20" r="6" fill="var(--ink)"/>
<circle cx="265" cy="20" r="7" fill="var(--bg)"/><path d="M261 16l8 8M269 16l-8 8" stroke="var(--break)" stroke-width="2" stroke-linecap="round"/>
<circle cx="300" cy="20" r="5.5" fill="var(--bg)" stroke="var(--break)" stroke-width="2"/><circle cx="390" cy="20" r="5.5" fill="var(--bg)" stroke="var(--line)" stroke-width="1.5"/>
</svg>
` + body + `</main></body></html>`
}

// themeScript follows the system's light or dark until the person picks one
// with the moon button; the pick is kept in this browser, shared with the
// journey view and the projects overview.
const themeScript = `(function () {
  var saved = null; try { saved = localStorage.getItem('hopwake-theme'); } catch (e) {}
  var mq = matchMedia('(prefers-color-scheme: dark)');
  var apply = function (t) { document.documentElement.dataset.theme = t; };
  apply(saved || (mq.matches ? 'dark' : 'light'));
  mq.addEventListener('change', function (e) { if (!saved) apply(e.matches ? 'dark' : 'light'); });
  document.addEventListener('DOMContentLoaded', function () {
    document.getElementById('themeBtn').onclick = function () {
      saved = document.documentElement.dataset.theme === 'dark' ? 'light' : 'dark';
      apply(saved);
      try { localStorage.setItem('hopwake-theme', saved); } catch (e) {}
    };
  });
})();`

// signInHTML asks the person to sign in, keeping the view they asked for:
// browsers never send the part after #, so the page adds it to next.
func (g *guard) signInHTML(next string) string {
	label := "Sign in"
	if g.provider != "" {
		label = "Sign in with " + g.provider
	}
	return shell(fmt.Sprintf(`<h1>Where readings stop, and why</h1>
<p>Hopwake follows each device's readings through every hop of the pipeline. Sign in to see your projects.</p>
<a class="go" id="go" href="%s">%s</a>
<script>document.getElementById("go").href = "/auth/login?next=" + encodeURIComponent(location.pathname + location.search + location.hash)</script>`,
		html.EscapeString(next), html.EscapeString(label)))
}

// notAllowedHTML says the person is signed in but has no role here.
func notAllowedHTML(user, project string) string {
	where := "to any project here"
	if project != "" {
		where = "to " + project
	}
	return shell(fmt.Sprintf(`<h1>You have no access %s</h1>
<p>You are signed in as <span class="mono">%s</span>. Ask whoever runs this Hopwake to add you to its access file.</p>
<form method="post" action="/auth/logout"><button class="go plain" type="submit">Sign out</button></form>`,
		html.EscapeString(where), html.EscapeString(user)))
}

var signedOutPage = shell(`<h1>You are signed out</h1>
<p>Sign in again to follow your devices' readings.</p>
<a class="go" href="/auth/login">Sign in</a>`)

// serveSmall writes one of the small pages.
func serveSmall(w http.ResponseWriter, status int, page string) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(page))
}
