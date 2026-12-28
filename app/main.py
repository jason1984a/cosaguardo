import os
import sys
import signal

# ⚠️ ERA MANCANTE, e non si vedeva. _fetch_googlebot_nets() usa requests, ma
# l'unico "import requests" del file stava DENTRO un'altra funzione: un import
# dentro una funzione lega il nome solo a quella, non al modulo. Quindi la
# funzione falliva sempre con "name 'requests' is not defined", l'except la
# zittiva, e la lista degli intervalli IP di Googlebot restava vuota.
#
# Conseguenza: _is_verified_googlebot() non poteva mai confermare nessuno, e
# Googlebot — che scansiona dagli USA — finiva nel blocco geografico insieme a
# tutti gli altri. Cioe' esattamente il contrario di quello che il commento
# dentro al middleware dichiara di voler garantire.
import requests
from fastapi import FastAPI, Form, Request, HTTPException, Query
from fastapi.responses import JSONResponse, HTMLResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from fastapi import Body
from starlette.middleware.sessions import SessionMiddleware
from starlette.exceptions import HTTPException as StarletteHTTPException
from app.taste_profile import build_taste_profile
from app.dashboard_recommendations import build_dashboard_recommendations
from app.db import (
    init_db,
    get_user_by_email,
    create_user,
    verify_user,
    get_user_by_id,
    create_search,
    get_searches_by_user,
    get_daily_recommendations,
    save_daily_recommendations,
    get_liked_states_by_user,
    get_seen_titles_by_user,
    get_disliked_titles_by_user,
    get_title_states_map,
    upsert_title_state,
    get_title_state,
    get_user_stats,
    get_home_picks,
    save_home_picks,
    save_user_onboarding,
    get_admin_stats,
    get_poster_cache,
    save_poster_cache,
    get_search_cache,
    save_search_cache,
    set_series_tracking,
    delete_series_tracking,
    get_series_tracking,
    list_series_tracking,
    get_seen_titles_full,
    get_watchlist_titles_full,
    get_series_seasons_cache,
    get_series_seasons_cache_batch,
    upsert_series_seasons_cache,
    add_streaming_alert,
    list_streaming_alerts,
    streaming_alerts_stats,
    top_requested_titles,
    get_series_episodes_cache,
    upsert_series_episodes_cache,
    needs_onboarding,
    complete_onboarding,
    delete_user_completely,
    crea_api_token,
    utente_da_api_token,
    revoca_api_token,
    revoca_token_utente,
    get_user_by_apple_id,
    collega_apple_id,
)
from datetime import datetime
from core.recommendation_api import (
    recommend_from_seed_titles,
    search_movies,
    get_movie_tmdb_info,
    get_trending_tmdb,
    get_watch_providers,
    get_now_playing,
    get_upcoming,
    get_top_rated_recent,
    get_detail_movie,
    get_detail_tv,
    get_tv_season_episodes,
    get_cinema_news,
    search_movies_fast,
    get_person_detail,
    get_scopri_results,
    get_scopri_strips,
    get_similar_movies_tmdb,
    get_popular_by_genre_tmdb,
    get_franchise_key,
    is_same_franchise,
    get_amazon_bounty_link,
)

from core.recommendation_tv import recommend_tv_from_seed_titles, search_tv_series, find_tv_by_title
from core.prompt_libero import interpreta, interpreta_con_ai, valida_estratto, descrivi
from core.seo_pages import (
    get_title_by_slug, list_seo_titles, list_all_slugs_for_sitemap,
    populate_seo_titles_db, seo_titles_count, slugify, get_similar_for_seo,
    get_slug_by_tmdb_id,
    # Refresh settimanale + admin dashboard
    weekly_seo_refresh, get_last_refresh_info, list_recent_refresh_log,
    get_seo_stats, get_seasons_bump_info,
)
from core.push import (
    init_push_db, save_subscription, is_configured as push_is_configured,
    VAPID_PUBLIC_KEY,
)
from core.alerts_job import check_and_notify_alerts

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.append(BASE_DIR)

# ─── Bot detection (anti-OOM su crawl massiccio) ────────────────────────
_BOT_UA_PATTERNS = (
    "bot", "crawler", "spider", "googlebot", "bingbot", "yandex",
    "duckduckbot", "baiduspider", "slurp", "facebookexternalhit",
    "twitterbot", "linkedinbot", "applebot", "semrushbot", "ahrefsbot",
    "mj12bot", "petalbot", "pinterestbot",
)


def _is_bot(request: Request) -> bool:
    """True se l'User-Agent sembra un bot/crawler. Case-insensitive."""
    ua = (request.headers.get("user-agent") or "").lower()
    if not ua:
        return True  # UA vuoto è quasi sempre bot/script
    return any(p in ua for p in _BOT_UA_PATTERNS)


# ─── Cache trending home (TTL 10 minuti) ───────────────────────────────────
import time as _time
_trending_cache: dict = {"data": None, "ts": 0.0}
_TRENDING_TTL = 600  # secondi


def get_trending_cached(limit: int = 12) -> list:
    now = _time.time()
    if _trending_cache["data"] is not None and (now - _trending_cache["ts"]) < _TRENDING_TTL:
        return _trending_cache["data"]
    fresh = get_trending_tmdb(limit=limit)
    if fresh:
        _trending_cache["data"] = fresh
        _trending_cache["ts"] = now
    return fresh or _trending_cache.get("data") or []
# ───────────────────────────────────────────────────────────────────────────

# ─── Cache now_playing / upcoming (TTL 6 ore) ─────────────────────────────
_cinema_cache: dict = {"now_playing": None, "upcoming": None, "ts": 0.0}
_CINEMA_TTL = 21600  # 6 ore — le uscite cambiano lentamente


def get_cinema_cached() -> dict:
    now = _time.time()
    if _cinema_cache["now_playing"] is not None and (now - _cinema_cache["ts"]) < _CINEMA_TTL:
        return _cinema_cache
    np = get_now_playing(limit=10)
    up = get_upcoming(limit=10)
    if np or up:
        _cinema_cache["now_playing"] = np
        _cinema_cache["upcoming"] = up
        _cinema_cache["ts"] = now
    return _cinema_cache
# ──────────────────────────────────────────────────────────────────────────

# ─── Cache top rated recent (TTL 24 ore) ──────────────────────────────────
_toprated_cache: dict = {"data": None, "ts": 0.0}
_TOPRATED_TTL = 86400  # 24 ore — shufflato con seed giornaliero


def get_toprated_cached(limit: int = 10) -> list:
    now = _time.time()
    if _toprated_cache["data"] is not None and (now - _toprated_cache["ts"]) < _TOPRATED_TTL:
        return _toprated_cache["data"]
    fresh = get_top_rated_recent(limit=limit)
    if fresh:
        _toprated_cache["data"] = fresh
        _toprated_cache["ts"] = now
    return fresh or _toprated_cache.get("data") or []
# ──────────────────────────────────────────────────────────────────────────

# Logger di modulo per main.py.
# Eccezioni che prima venivano silenziosamente swallow ora finiscono nei log
# di Render (visibili con grep "[cosaguardo]"). Severità:
#   - DEBUG: fallimenti previsti/normali (es. 1 poster mancante in un batch)
#   - WARNING: anomalie recuperate dal fallback (es. enrichment template fallito)
#   - ERROR/exception: bug veri da investigare
import logging as _logging_main
log = _logging_main.getLogger("cosaguardo")

app = FastAPI()
app.add_middleware(SessionMiddleware, secret_key=os.environ.get("SECRET_KEY", "cosaguardo-secret-key"))


# ─── Restart programmato per gestire memory drift ───────────────────────
# Python tende a NON rilasciare memoria al kernel anche dopo GC (high water
# mark del processo). Combinato con un piccolo leak residuo, la memoria
# cresce di ~5% RAM all'ora. Senza intervento, Render OOM-killa l'istanza
# ogni 8-10h in modo NON controllato (request in corso fail con 502).
#
# Soluzione: thread daemon che ogni N ore manda SIGTERM al processo.
# Uvicorn intercetta, fa graceful shutdown (drena le request entro ~30s),
# Render rileva il processo terminato e fa restart automatico. Memoria
# resettata in modo controllato, downtime ~30-60s.
#
# Disabilitabile via env DISABLE_AUTO_RESTART=1 (es. per debug).
# Configurabile via env AUTO_RESTART_HOURS (default 6).
_AUTO_RESTART_HOURS = float(os.environ.get("AUTO_RESTART_HOURS", "6"))


def _scheduled_restart_worker():
    """Worker del thread daemon: dorme N ore, poi invia SIGTERM al processo."""
    import time
    seconds = _AUTO_RESTART_HOURS * 3600
    time.sleep(seconds)
    try:
        # Logging visibile in Render → Logs per audit
        import logging
        logging.getLogger("cosaguardo").warning(
            "_scheduled_restart: %.1fh trascorse, invio SIGTERM per restart pulito (memory cleanup)",
            _AUTO_RESTART_HOURS
        )
    except Exception:
        pass
    # SIGTERM al processo: Uvicorn lo intercetta, finisce le request in corso
    # (max 30s di default), poi termina. Render rileva exit code e fa restart.
    os.kill(os.getpid(), signal.SIGTERM)


@app.on_event("startup")
def _start_scheduled_restart_thread():
    """Avvia il thread di restart programmato all'avvio dell'app.
    Skippato in dev/test via env DISABLE_AUTO_RESTART=1."""
    if os.environ.get("DISABLE_AUTO_RESTART"):
        return
    # Import qui per evitare ordering issues con threading globale
    import threading
    t = threading.Thread(
        target=_scheduled_restart_worker,
        daemon=True,
        name="scheduled_restart"
    )
    t.start()
    try:
        import logging
        logging.getLogger("cosaguardo").info(
            "_scheduled_restart: thread avviato, restart programmato fra %.1fh",
            _AUTO_RESTART_HOURS
        )
    except Exception:
        pass


# ─── SEO REFRESH SCHEDULER ───────────────────────────────────────────────
# Job settimanale che aggiorna le pagine SEO: refresh evergreen, aggiunge new releases,
# detect nuove stagioni. Vedi core/seo_pages.py::weekly_seo_refresh.
#
# Strategia:
# - Allo startup controlla `last_run` in DB (seo_refresh_log)
# - Se ultimo run >7gg fa (o assente) → CATCHUP: esegue subito in background
# - In ogni caso schedula il prossimo lunedì 03:00 Europe/Rome via threading.Timer
# - Al completamento del job, rischedula per il lunedì successivo
#
# Resistenza al restart 6h: ad ogni startup ricalcola "tempo al prossimo lunedì 03:00"
# e si re-arma. Se il restart cade durante il job, perdiamo solo l'esecuzione corrente
# ma il prossimo run sarà schedulato correttamente al successivo startup.
#
# Disabilitabile via env DISABLE_SEO_REFRESH=1 (per debug locale).

def _seconds_until_next_monday_3am_rome() -> float:
    """
    Calcola i secondi mancanti al prossimo lunedì 03:00 Europe/Rome (gestisce DST).

    Implementazione: usa zoneinfo (stdlib Python 3.9+) per timezone Rome.
    Se oggi è lunedì e sono prima delle 03:00 → restituisce i secondi fino alle 03:00 di oggi.
    Altrimenti → secondi fino al prossimo lunedì 03:00.
    """
    from datetime import datetime, timedelta
    try:
        from zoneinfo import ZoneInfo
        tz = ZoneInfo("Europe/Rome")
    except Exception:
        # Fallback se zoneinfo non disponibile: usa UTC+1 fisso (no DST handling).
        # Su Render con Python 3.11+ zoneinfo è sempre disponibile.
        from datetime import timezone
        tz = timezone(timedelta(hours=1))

    now = datetime.now(tz)
    # weekday(): lunedì=0, ... domenica=6
    days_to_monday = (0 - now.weekday()) % 7  # 0 se oggi è lunedì
    target = (now + timedelta(days=days_to_monday)).replace(hour=3, minute=0, second=0, microsecond=0)
    if target <= now:
        # Già passate le 03:00 di lunedì → vai al prossimo lunedì
        target += timedelta(days=7)
    return (target - now).total_seconds()


def _seo_refresh_worker():
    """Worker del thread daemon: dorme fino al prossimo lunedì 03:00, esegue, ri-arma."""
    import time as _time
    while True:
        sleep_s = _seconds_until_next_monday_3am_rome()
        log.info(
            "_seo_refresh: prossima esecuzione fra %.1fh (%.0fs)",
            sleep_s / 3600, sleep_s
        )
        _time.sleep(sleep_s)
        try:
            log.info("_seo_refresh: avvio weekly_seo_refresh (trigger=scheduler)")
            result = weekly_seo_refresh(trigger="scheduler")
            log.info("_seo_refresh: completato — %s", result)
        except Exception as e:
            # Catturato già internamente da weekly_seo_refresh (errors nel log DB),
            # ma logghiamo qui per visibilità su Render Logs.
            log.exception("_seo_refresh: errore non gestito: %s", e)
        # Loop continua → ricalcola prossimo lunedì


def _seo_catchup_if_overdue():
    """Allo startup: se l'ultimo refresh è >7gg fa, esegue subito in background.
    Skippato in dev via DISABLE_SEO_REFRESH=1."""
    try:
        last = get_last_refresh_info()
        if last and last.get("started_at"):
            age_days = (_time.time() - last["started_at"]) / 86400
            if age_days < 7:
                log.info(
                    "_seo_refresh: ultimo run %.1fgg fa, niente catchup",
                    age_days
                )
                return
            log.info(
                "_seo_refresh: ultimo run %.1fgg fa (>7gg) → catchup in background",
                age_days
            )
        else:
            log.info("_seo_refresh: nessun run precedente → catchup in background")

        # Esegui in thread separato per non bloccare lo startup
        import threading
        threading.Thread(
            target=lambda: weekly_seo_refresh(trigger="startup_catchup"),
            daemon=True,
            name="seo_catchup"
        ).start()
    except Exception as e:
        log.exception("_seo_refresh: errore in _seo_catchup_if_overdue: %s", e)


@app.on_event("startup")
def _start_seo_refresh_scheduler():
    """Avvia scheduler SEO + esegue catchup se in ritardo.
    Disabilitabile via env DISABLE_SEO_REFRESH=1 (per dev/test)."""
    if os.environ.get("DISABLE_SEO_REFRESH"):
        log.info("_seo_refresh: SKIP (DISABLE_SEO_REFRESH set)")
        return

    # 1. Catchup se ultimo run >7gg
    _seo_catchup_if_overdue()

    # 2. Avvia thread per prossimo lunedì 03:00
    import threading
    t = threading.Thread(
        target=_seo_refresh_worker,
        daemon=True,
        name="seo_refresh_scheduler"
    )
    t.start()
    log.info("_seo_refresh: scheduler avviato (prossimo lunedì 03:00 Europe/Rome)")


# ─── Scheduler giornaliero: notifica arrivi streaming (web push) ──────────
def _seconds_until_next_hour_rome(hour: int = 4) -> float:
    from datetime import datetime, timedelta
    try:
        from zoneinfo import ZoneInfo
        tz = ZoneInfo("Europe/Rome")
    except Exception:
        tz = None
    now = datetime.now(tz)
    nxt = now.replace(hour=hour, minute=0, second=0, microsecond=0)
    if nxt <= now:
        nxt = nxt + timedelta(days=1)
    return max(60.0, (nxt - now).total_seconds())


def _alerts_worker():
    while True:
        try:
            _time.sleep(_seconds_until_next_hour_rome(4))
            res = check_and_notify_alerts()
            log.info("alerts_job: run completata %s", res)
        except Exception as e:
            log.warning("alerts_worker: errore: %s", e)
            _time.sleep(3600)


@app.on_event("startup")
def _start_alerts_scheduler():
    """Job giornaliero (04:00 Europe/Rome): rileva arrivi in streaming e notifica.
    Disabilitabile via env DISABLE_ALERTS_JOB=1."""
    if os.environ.get("DISABLE_ALERTS_JOB"):
        log.info("alerts_job: SKIP (DISABLE_ALERTS_JOB set)")
        return
    import threading
    threading.Thread(target=_alerts_worker, daemon=True, name="alerts_scheduler").start()
    log.info("alerts_job: scheduler avviato (giornaliero 04:00 Europe/Rome)")


@app.on_event("startup")
def _scalda_cache_scopri():
    """
    Riempie in anticipo la cache di /scopri per le viste senza filtri.

    ⚠️ La cache di get_scopri_results vive nel processo: dopo ogni deploy e'
    vuota, e il primo che apre "Scopri" paga la chiamata a TMDb per tutti.
    Quella vista — nessun filtro, pagina 1 — e' esattamente cio' che vede
    chiunque apra la schermata, quindi vale la pena averla pronta prima che
    arrivi la prima richiesta.

    Si scaldano SOLO le due viste iniziali (film e serie). Precaricare anche
    le combinazioni di filtri sarebbe una scommessa su quali sceglie
    l'utente, pagata in chiamate TMDb a ogni riavvio: le combinazioni le
    riempie l'uso reale, che e' il criterio giusto.
    """
    import threading

    def _lavora():
        try:
            from core.recommendation_api import get_scopri_results
            for tipo in ("film", "serie"):
                try:
                    r = get_scopri_results(tipo=tipo, page=1)
                    log.info("scopri_warmup: %s pronto (%d titoli)",
                             tipo, len((r or {}).get("results") or []))
                except Exception as e:
                    log.warning("scopri_warmup: %s fallito: %s", tipo, e)
        except Exception as e:
            log.warning("scopri_warmup: non avviato: %s", e)

    # In un thread a parte: lo startup non deve aspettare la rete, altrimenti
    # un TMDb lento ritarderebbe l'avvio di tutto il sito.
    threading.Thread(target=_lavora, daemon=True, name="scopri_warmup").start()


# ─── Anti-scanner middleware ─────────────────────────────────────────────
# Intercetta tentativi di scan verso path PHP/WordPress noti che NON esistono
# nel sito (Python/FastAPI). Risponde 404 immediato senza far girare il router
# o generare entry nel perf logger. Riduce CPU e log noise.
from fastapi.responses import PlainTextResponse as _PlainTextResponse

# Path con questi suffissi → 404 immediato (sono tutti probe scanner)
_SCANNER_BLOCK_SUFFIXES = (".php", ".asp", ".aspx", ".jsp", ".cgi", ".env")
# Path che iniziano con questi prefissi → 404 immediato (anche senza estensione)
_SCANNER_BLOCK_PREFIXES = (
    "/wp-admin", "/wp-content", "/wp-includes", "/wp-login",
    "/wp-trackback", "/xmlrpc", "/cgi-bin", "/.git",
    "/.well-known/log", "/.well-known/admin",
    "/themes/", "/plugins/", "/uploads/", "/admin.php",
)


# ─── Redirect 301 dal vecchio dominio onrender.com → cosaguardo.com ──────
# Dopo il move al dominio custom restano backlink, condivisioni Whatsapp e
# bookmark vecchi che puntano al *.onrender.com originale. Per UX e per
# consolidare link equity SEO, 301 redirect verso il dominio brand.
# 301 (permanent) segnala a Google "il sito è migrato definitivamente";
# eventuale page rank sul vecchio dominio si trasferisce al nuovo.
# Preserva path e query string così l'utente atterra ESATTAMENTE dove voleva.
@app.middleware("http")
async def redirect_legacy_domain(request: Request, call_next):
    host = (request.headers.get("host") or "").lower()
    if "onrender.com" in host:
        target = f"https://cosaguardo.com{request.url.path}"
        if request.url.query:
            target += f"?{request.url.query}"
        return RedirectResponse(url=target, status_code=301)
    return await call_next(request)


# ─── EMERGENZA: blocco scraper da datacenter sulle pagine pesanti ──────────
# I bot colpiscono l'IP di origine di Render saltando Cloudflare. Header non
# affidabili (X-CG-Edge strippato da Render; cf-ray aggiunto da Render anche
# ai colpi diretti). MA cf-connecting-ip riporta in modo affidabile l'IP REALE
# del cliente (verificato: utente vero = 93.37.x residenziale; bot = 17.x Apple
# / AWS). Nessun utente residenziale naviga da un datacenter → blocchiamo le
# pagine pesanti quando l'IP reale è di un cloud noto. Estendibile se i bot
# cambiano rete. Disattivabile con env EDGE_GUARD="0" (default attivo).
import ipaddress as _ipaddress
import asyncio as _asyncio_seo

_DATACENTER_CIDRS = [
    "17.0.0.0/8",      # Apple (sorgente dominante del primo flood)
    "3.0.0.0/8",       # AWS
    "18.208.0.0/13",   # AWS us-east
    "34.192.0.0/10",   # AWS us-east  (NB: NON include 34.64/10 di Google)
    "44.192.0.0/10",   # AWS
    "52.0.0.0/8",      # AWS
    "54.144.0.0/12",   # AWS
    "54.160.0.0/11",   # AWS
    "54.224.0.0/11",   # AWS
    "98.80.0.0/12",    # AWS
    "100.24.0.0/13",   # AWS
]
_DATACENTER_NETS = [_ipaddress.ip_network(c) for c in _DATACENTER_CIDRS]
_EDGE_GUARD = os.environ.get("EDGE_GUARD", "1") == "1"
# /api/v1/ espone in JSON gli STESSI dati delle schede: senza aggiungerlo qui
# offrirebbe agli scraper una porta piu' comoda di quella che abbiamo chiuso.
#
# ⚠️ CORREZIONE 10/11/2026 — "gli utenti dell'app sono in Italia, quindi per
# loro non cambia nulla" era vero per gli utenti e falso per chi l'app la deve
# approvare: App Review prova dalla California e prendeva 403 su OGNI chiamata,
# cioe' vedeva una home vuota. Da ora l'app passa con la sua chiave
# (_is_app_client), e il carico lo tiene _rate_limited, non la geografia.
_EDGE_PROTECTED_PREFIXES = ("/film/", "/serie/", "/persona/", "/api/v1/")

# Geo-restrizione delle pagine profonde: CosaGuardo serve l'Italia. Su /film,
# /serie, /persona il traffico NON italiano è ~100% scraper (la 2ª ondata
# arrivava da ISP residenziali vietnamiti, che la blocklist datacenter non
# prende). Header cf-ipcountry (affidabile, arriva fino all'app). Default
# "IT"; estendibile via env EDGE_ALLOWED_COUNTRIES (es. "IT,SM,VA,CH").
# Le pagine SEO /dove-vedere NON sono toccate (Googlebot deve raggiungerle).
#
# ⚠️ CORREZIONE 13/08/2026 — qui c'era scritto che bloccare Googlebot su
# queste pagine "non costa SEO perché sono noindex". È FALSO, ed è costato
# dieci settimane: un noindex viene applicato solo se Googlebot RIESCE A
# LEGGERE la pagina. Ricevendo 403 non vedeva mai il meta tag, quindi le
# ~31.000 URL già indicizzate restavano nell'indice a tempo indeterminato
# (grafico Search Console piatto dal 06/06, subito dopo il deploy di PR-3).
# Da ora Googlebot passa: vedi _is_googlebot_ip().
_EDGE_ALLOWED_COUNTRIES = {
    c.strip().upper()
    for c in os.environ.get("EDGE_ALLOWED_COUNTRIES", "IT,SM,VA").split(",")
    if c.strip()
}

# ── RICONOSCIMENTO GOOGLEBOT ────────────────────────────────────────────────
# Verifica per intervalli IP UFFICIALI pubblicati da Google, non per
# user-agent: lo user-agent lo falsifica chiunque, ed è la prima cosa che
# fanno gli scraper. La lista viene scaricata e rinfrescata ogni 24h.
#
# Fail-closed: se la lista non è disponibile Googlebot resta bloccato e
# viene loggato un warning. Meglio un giorno di blocco che riaprire le
# pagine profonde a chiunque dichiari di essere Google.
_GOOGLEBOT_IPS_URL = "https://developers.google.com/static/search/apis/ipranges/googlebot.json"
_GBOT_TTL = 60 * 60 * 24
_gbot_nets: list = []
_gbot_ts: float = 0.0
_gbot_lock = _asyncio_seo.Lock()


def _fetch_googlebot_nets() -> list:
    """Scarica gli intervalli IP di Googlebot. Bloccante: va chiamata in thread."""
    try:
        r = requests.get(_GOOGLEBOT_IPS_URL, timeout=8)
        r.raise_for_status()
        nets = []
        for entry in r.json().get("prefixes", []):
            cidr = entry.get("ipv4Prefix") or entry.get("ipv6Prefix")
            if cidr:
                try:
                    nets.append(_ipaddress.ip_network(cidr))
                except ValueError:
                    continue
        return nets
    except Exception as e:
        log.warning("Googlebot IP ranges: download fallito (%s)", e)
        return []


async def _ensure_googlebot_nets() -> None:
    """Rinfresca la lista se scaduta, senza mai bloccare l'event loop."""
    global _gbot_ts
    now = _time.time()
    if _gbot_nets and (now - _gbot_ts) < _GBOT_TTL:
        return
    if _gbot_lock.locked():
        return                      # un altro task sta già aggiornando
    async with _gbot_lock:
        nets = await _asyncio_seo.to_thread(_fetch_googlebot_nets)
        if nets:
            _gbot_nets[:] = nets
            _gbot_ts = now
            log.info("Googlebot IP ranges: caricati %d intervalli", len(nets))


def _is_googlebot_ip(ip: str) -> bool:
    """Verifica per intervalli IP ufficiali (via rapida, nessun DNS)."""
    if not ip or not _gbot_nets:
        return False
    try:
        addr = _ipaddress.ip_address(ip)
    except ValueError:
        return False
    return any(addr in net for net in _gbot_nets)


# Seconda via, indipendente dalla lista scaricata: e' il metodo di verifica
# documentato da Google. Reverse DNS -> l'hostname deve finire in
# googlebot.com / google.com -> forward DNS -> deve ritornare allo stesso IP.
# Serve da rete di sicurezza se il download della lista dovesse fallire.
_GBOT_DNS_CACHE: dict = {}          # ip -> (esito bool, timestamp)
_GBOT_DNS_TTL = 60 * 60 * 24
_GBOT_HOST_SUFFIXES = (".googlebot.com", ".google.com", ".googleusercontent.com")


def _verify_googlebot_dns(ip: str) -> bool:
    import socket
    cached = _GBOT_DNS_CACHE.get(ip)
    now = _time.time()
    if cached and (now - cached[1]) < _GBOT_DNS_TTL:
        return cached[0]
    ok = False
    try:
        host = socket.gethostbyaddr(ip)[0].lower().rstrip(".")
        if host.endswith(_GBOT_HOST_SUFFIXES):
            _, _, addrs = socket.gethostbyname_ex(host)
            ok = ip in addrs
    except Exception:
        ok = False
    # Cache anche i "no": una botnet con migliaia di IP non deve poter
    # innescare una risoluzione DNS a ogni richiesta.
    if len(_GBOT_DNS_CACHE) > 5000:
        _GBOT_DNS_CACHE.clear()
    _GBOT_DNS_CACHE[ip] = (ok, now)
    return ok


async def _is_verified_googlebot(request: Request, ip: str) -> bool:
    """
    True solo per Googlebot autentico.

    Lo user-agent NON autorizza nulla: e' solo un pre-filtro economico per
    decidere se vale la pena fare la verifica vera. Senza di esso, ogni IP
    della botnet estera innescherebbe una risoluzione DNS.
    """
    ua = (request.headers.get("user-agent") or "").lower()
    if "googlebot" not in ua and "google-inspectiontool" not in ua:
        return False
    await _ensure_googlebot_nets()
    if _is_googlebot_ip(ip):
        return True
    if _gbot_nets:
        # Lista disponibile e IP non incluso: e' un impostore.
        return False
    # Lista non disponibile: si ripiega sulla verifica DNS.
    return await _asyncio_seo.to_thread(_verify_googlebot_dns, ip)

# ── PASSAGGIO PER LE ANTEPRIME SOCIAL (Meta) ────────────────────────────────
# Quando un utente incolla il link di una scheda su WhatsApp, Messenger,
# Facebook o Instagram, la pagina NON viene letta dal suo telefono: la legge un
# server di Meta, che sta negli Stati Uniti. La geo-restrizione gli rispondeva
# 403 e l'anteprima usciva come URL nudo, senza locandina ne' titolo — mentre i
# tag Open Graph in detail.html erano corretti da sempre. Confermato col
# Sharing Debugger di Meta: Response Code 403.
#
# ATTENZIONE AL METODO DI VERIFICA. Per Googlebot il DNS inverso e' la
# procedura ufficiale documentata da Google. Per Meta NON lo e': molti IP dei
# suoi crawler non hanno un PTR utile, e un primo tentativo basato sul DNS
# inverso ha lasciato il 403 dov'era. La procedura che Meta documenta e'
# un'altra: user-agent facebookexternalhit/facebookcatalog COME PRE-FILTRO,
# piu' la verifica che l'IP appartenga all'AS32934 (Meta Platforms).
# Gli intervalli si leggono dal registro RADB e cambiano spesso, quindi vanno
# riletti periodicamente e non scritti a mano nel codice.
#
# Il passaggio e' tenuto STRETTO di proposito, tre paletti:
#   1. solo /film/ e /serie/  (NON /persona/: nessuno condivide un attore, e
#      ogni prefisso in piu' e' superficie in piu')
#   2. solo GET e HEAD  (niente POST: fuori ricerca, login, motore consigli)
#   3. IP dentro AS32934, mai lo user-agent da solo
# Il risultato e' una superficie PIU' PICCOLA di quella gia' concessa a
# Googlebot, che passa su tutti i prefissi protetti e senza limiti di metodo.
_META_SHARE_PREFIXES = ("/film/", "/serie/")
_META_UA_HINTS       = ("facebookexternalhit", "facebookcatalog")
_META_ASN            = "AS32934"
_META_WHOIS_HOST     = "whois.radb.net"
_META_WHOIS_PORT     = 43
_META_TTL            = 60 * 60 * 24
_meta_nets: list = []
_meta_ts: float = 0.0
_meta_lock = _asyncio_seo.Lock()


def _fetch_meta_nets() -> list:
    """
    Legge gli intervalli IP dell'AS32934 dal registro RADB.
    Bloccante: va chiamata in thread. Protocollo whois: si apre una socket
    sulla porta 43, si manda la query terminata da newline e si legge fino
    alla chiusura. Nessuna dipendenza esterna.
    """
    import socket
    try:
        with socket.create_connection((_META_WHOIS_HOST, _META_WHOIS_PORT), timeout=8) as s:
            s.sendall(f"-i origin {_META_ASN}\r\n".encode())
            chunks = []
            while True:
                buf = s.recv(8192)
                if not buf:
                    break
                chunks.append(buf)
        testo = b"".join(chunks).decode("utf-8", "ignore")
    except Exception as e:
        log.warning("Meta AS32934: lettura RADB fallita (%s)", e)
        return []

    nets = []
    for riga in testo.splitlines():
        campo, _, valore = riga.partition(":")
        if campo.strip().lower() not in ("route", "route6"):
            continue
        try:
            nets.append(_ipaddress.ip_network(valore.strip(), strict=False))
        except ValueError:
            continue

    # Difesa contro risposte troncate o malformate: se il registro restituisce
    # una manciata di prefissi rispetto alle centinaia attese, meglio non
    # fidarsi e riprovare al giro dopo che consolidare una lista parziale.
    if len(nets) < 20:
        log.warning("Meta AS32934: solo %d prefissi, risposta ignorata", len(nets))
        return []
    return nets


async def _ensure_meta_nets() -> None:
    """Rinfresca la lista se scaduta, senza mai bloccare l'event loop."""
    global _meta_ts
    now = _time.time()
    if _meta_nets and (now - _meta_ts) < _META_TTL:
        return
    if _meta_lock.locked():
        return                      # un altro task sta gia' aggiornando
    async with _meta_lock:
        nets = await _asyncio_seo.to_thread(_fetch_meta_nets)
        if nets:
            _meta_nets[:] = nets
            _meta_ts = now
            log.info("Meta AS32934: caricati %d intervalli", len(nets))


def _is_meta_ip(ip: str) -> bool:
    """
    True se l'IP e' dentro AS32934.

    FALLISCE CHIUSO: se la lista non e' disponibile (registro irraggiungibile,
    risposta malformata) restituisce False e il crawler viene bloccato come
    prima. Le anteprime smettono di funzionare per qualche ora, ma non si apre
    nessun varco. E' una scelta deliberata: l'alternativa — una lista di
    prefissi scritta a mano — invecchia in silenzio e un prefisso sbagliato
    aprirebbe l'accesso alla rete di qualcun altro.
    """
    if not ip or not _meta_nets:
        return False
    try:
        addr = _ipaddress.ip_address(ip)
    except ValueError:
        return False
    return any(addr in net for net in _meta_nets)


async def _is_verified_meta_crawler(request: Request, ip: str) -> bool:
    """True solo per il crawler anteprime di Meta, su una scheda, in lettura."""
    if request.method not in ("GET", "HEAD"):
        return False
    if not request.url.path.startswith(_META_SHARE_PREFIXES):
        return False
    ua = (request.headers.get("user-agent") or "").lower()
    # Lo user-agent NON autorizza niente: e' solo un pre-filtro economico, che
    # evita di tenere in memoria una lista di reti per il traffico normale.
    if not any(h in ua for h in _META_UA_HINTS):
        return False
    await _ensure_meta_nets()
    return _is_meta_ip(ip)


# ── ACCESSO RISERVATO PER COLLABORATORI ─────────────────────────────────────
# Serve a chi lavora al progetto dall'estero (es. il freelance che produce le
# creativita' per gli annunci): la geo-restrizione sopra gli restituirebbe 403
# su /film e /serie, e la VPN non basta perche' molte VPN escono da IP di
# datacenter, bloccati dal controllo precedente a prescindere dal paese.
#
# Funzionamento: si visita UNA VOLTA cosaguardo.com/?access=TOKEN da qualsiasi
# pagina non protetta (la home non lo e'). Il middleware riconosce il token,
# deposita un cookie e da quel momento le pagine profonde si aprono.
#
# Se EDGE_BYPASS_TOKEN non e' impostata la funzione e' DISATTIVATA del tutto:
# nessun cookie puo' concedere accesso. Fail-closed voluto.
import hmac as _hmac

_EDGE_BYPASS_TOKEN = os.environ.get("EDGE_BYPASS_TOKEN", "").strip()
_EDGE_BYPASS_COOKIE = "cg_edge"
_EDGE_BYPASS_MAX_AGE = 60 * 60 * 24 * 180   # 180 giorni


def _edge_token_matches(value: str) -> bool:
    """Confronto a tempo costante: evita di far dedurre il token dai tempi."""
    if not _EDGE_BYPASS_TOKEN or not value:
        return False
    try:
        return _hmac.compare_digest(str(value), _EDGE_BYPASS_TOKEN)
    except Exception:
        return False


def _has_edge_bypass(request: Request) -> bool:
    return _edge_token_matches(request.cookies.get(_EDGE_BYPASS_COOKIE, ""))


def _real_client_ip(request: Request) -> str:
    ip = request.headers.get("cf-connecting-ip") or (request.client.host if request.client else "")
    return (ip or "").strip()


def _is_datacenter_ip(ip: str) -> bool:
    try:
        addr = _ipaddress.ip_address(ip)
    except ValueError:
        return False
    return any(addr in net for net in _DATACENTER_NETS)


# ── CHIAVE DELL'APP ─────────────────────────────────────────────────────────
# Serve a una cosa sola: far passare l'app iOS sul geo-guard di /api/v1/.
# App Review prova le app dalla California, e con la sola restrizione
# geografica il revisore vedeva una home vuota e una ricerca muta.
#
# ⚠️ NON E' UN SEGRETO, ed e' importante non raccontarsela: la chiave viaggia
# dentro il binario dell'app, e chi scarica l'IPA la estrae con `strings`.
# Quello che cambia e' l'economia dell'attacco. Oggi /api/v1/ si scopre
# leggendo il sito e si chiama da qualunque parte del mondo; con la chiave uno
# scraper deve prima decidere di prendersela con CosaGuardo nello specifico.
# Ferma lo scraping opportunistico, che e' quello che ci aveva travolti; non
# ferma chi ci tiene.
#
# Per questo la chiave NON basta da sola: il freno vero e' _rate_limited piu'
# sotto, che si applica ANCHE a chi la chiave ce l'ha.
#
# Piu' chiavi separate da virgola: una rotazione costa una release sull'App
# Store, e finche' gli utenti non aggiornano la vecchia deve restare valida.
_APP_KEYS = tuple(
    k.strip() for k in os.environ.get("APP_API_KEYS", "").split(",") if k.strip()
)
_APP_KEY_HEADER = "x-cg-app"


def _is_app_client(request: Request) -> bool:
    """True se la richiesta porta una chiave dell'app valida."""
    if not _APP_KEYS:
        return False
    offerta = (request.headers.get(_APP_KEY_HEADER) or "").strip()
    if not offerta:
        return False
    # Si confrontano TUTTE le chiavi senza uscire alla prima che corrisponde:
    # un confronto che si ferma prima misura un tempo diverso, e il tempo si
    # legge da fuori.
    esito = False
    for k in _APP_KEYS:
        if _hmac.compare_digest(offerta, k):
            esito = True
    return esito


# ── LIMITE DI FREQUENZA SU /api/v1/ ─────────────────────────────────────────
# Finestra scorrevole per IP. Fino a oggi l'unica difesa contro i bot era la
# geografia: aprendo /api/v1/ all'app senza questo, non resterebbe niente.
#
# ⚠️ GLI OPERATORI MOBILI ITALIANI USANO CGNAT: centinaia di utenti dietro lo
# stesso IP pubblico. Un limite stretto non ferma gli scraper, ferma gli
# utenti in 4G. Il default e' volutamente largo: si stringe guardando i 429
# nei log, non a indovinare.
#
# ⚠️ Il conteggio vive NEL PROCESSO. Con un'istanza sola e' corretto; con due
# worker il limite reale raddoppia, e va spostato su uno store condiviso.
from collections import deque as _deque

_RL_FINESTRA = float(os.environ.get("API_RATE_WINDOW", "60"))
_RL_MAX = int(os.environ.get("API_RATE_MAX", "300"))
_RL_POTA_OGNI = 500
_rl_colpi: dict = {}
_rl_dalla_potatura = 0


def _rate_limited(ip: str) -> bool:
    """True se questo IP ha gia' superato il limite nella finestra corrente."""
    global _rl_dalla_potatura
    if not ip or _RL_MAX <= 0:
        return False
    ora = _time.monotonic()
    taglio = ora - _RL_FINESTRA

    coda = _rl_colpi.get(ip)
    if coda is None:
        coda = _deque()
        _rl_colpi[ip] = coda
    while coda and coda[0] < taglio:
        coda.popleft()

    # Potatura periodica: senza, il dizionario cresce per sempre con un IP per
    # ogni visitatore mai passato di qui.
    _rl_dalla_potatura += 1
    if _rl_dalla_potatura >= _RL_POTA_OGNI:
        _rl_dalla_potatura = 0
        for k in [k for k, v in _rl_colpi.items() if not v or v[-1] < taglio]:
            _rl_colpi.pop(k, None)

    if len(coda) >= _RL_MAX:
        return True
    coda.append(ora)
    return False


@app.middleware("http")
async def block_direct_origin(request: Request, call_next):
    # Token passato in query su una qualsiasi pagina: vale per questa richiesta
    # e viene depositato come cookie in fondo, cosi' le successive passano.
    _grant_bypass = _edge_token_matches(request.query_params.get("access", ""))
    _bypass = _grant_bypass or _has_edge_bypass(request)

    _e_api = request.url.path.startswith("/api/v1/")

    # Limite di frequenza PRIMA di ogni altro controllo, e valido anche per chi
    # porta la chiave dell'app. E' il punto del disegno: il giorno in cui la
    # chiave esce dal binario, questa riga e' l'unica cosa che resta in piedi.
    if _e_api and not _bypass and _rate_limited(_real_client_ip(request)):
        return _PlainTextResponse("Too Many Requests", status_code=429)

    if _EDGE_GUARD and not _bypass and request.url.path.startswith(_EDGE_PROTECTED_PREFIXES):
        _ip = _real_client_ip(request)

        # 0) Googlebot DEVE passare, anche se scansiona dagli USA: e' l'unico
        #    modo perche' legga il meta noindex e tolga dall'indice le pagine
        #    che non vogliamo. Verifica per intervalli IP ufficiali, non per
        #    user-agent. (Vedi la nota storica su _EDGE_ALLOWED_COUNTRIES.)
        if await _is_verified_googlebot(request, _ip):
            return await call_next(request)

        # 0-bis) Crawler anteprime Meta (WhatsApp, Messenger, Facebook,
        #        Instagram). Stesso principio di Googlebot — verifica per IP,
        #        non per user-agent — ma con paletti piu' stretti: solo le
        #        schede, solo in lettura. Vedi _is_verified_meta_crawler.
        #        NB: deve stare PRIMA del filtro datacenter, perche' gli IP
        #        Meta sono a tutti gli effetti IP di datacenter.
        if await _is_verified_meta_crawler(request, _ip):
            return await call_next(request)

        # 0-ter) Client dell'app con chiave valida, solo su /api/v1/.
        #
        #        ⚠️ Passa PRIMA del filtro datacenter, e non per distrazione:
        #        la rete da cui App Review prova le app e' aziendale e puo'
        #        benissimo risultare un IP di datacenter. Mettendolo dopo
        #        avremmo riaperto il mondo e tenuto fuori proprio l'unico che
        #        deve entrare. Su questa corsia il freno e' il limite di
        #        frequenza qui sopra, non la geografia.
        if _e_api and _is_app_client(request):
            return await call_next(request)

        # 1) IP di datacenter noto → blocca
        if _is_datacenter_ip(_ip):
            return _PlainTextResponse("Forbidden", status_code=403)
        # 2) Paese noto e non consentito → blocca (prende la botnet residenziale
        #    estera). Se cf-ipcountry è assente, non blocchiamo per paese.
        country = (request.headers.get("cf-ipcountry") or "").upper()
        if country and country not in _EDGE_ALLOWED_COUNTRIES:
            return _PlainTextResponse("Forbidden", status_code=403)

    response = await call_next(request)

    if _grant_bypass:
        response.set_cookie(
            _EDGE_BYPASS_COOKIE, _EDGE_BYPASS_TOKEN,
            max_age=_EDGE_BYPASS_MAX_AGE,
            httponly=True, secure=True, samesite="lax", path="/",
        )
    return response


@app.middleware("http")
async def anti_scanner(request: Request, call_next):
    path = request.url.path
    # Bloccando per suffisso o prefisso
    if path.endswith(_SCANNER_BLOCK_SUFFIXES) or any(path.startswith(p) for p in _SCANNER_BLOCK_PREFIXES):
        return _PlainTextResponse("Not Found", status_code=404)
    return await call_next(request)


# ─── Anti-bot UA blocker ────────────────────────────────────────────────
# robots.txt è solo "advisory" — i bot maleducati lo ignorano. Questo middleware
# risponde 403 PRIMA di processare la richiesta, senza nemmeno toccare il DB.
# Riduce drasticamente il carico generato da AI scraper e SEO crawler abusivi.
#
# IMPORTANTE: tieniamo permessi Googlebot, Bingbot, DuckDuckBot, Yandex (utili
# per SEO). Blocchiamo solo bot che non portano traffico utente reale.
#
# Update list: tieni in sync con /robots.txt — gli UA bloccati qui sono quelli
# elencati con "Disallow: /" lì.
_BLOCKED_BOT_UAS = (
    # AI training/inference crawlers
    "gptbot", "chatgpt-user", "oai-searchbot", "anthropic-ai", "claudebot",
    "claude-web", "ccbot", "cohere-ai", "perplexitybot", "perplexity-user",
    "meta-externalagent", "bytespider", "imagesiftbot", "diffbot",
    "omgilibot", "facebookbot", "applebot-extended", "amazonbot",
    # SEO/marketing crawler aggressivi
    "semrushbot", "ahrefsbot", "mj12bot", "dotbot", "blexbot", "petalbot",
    "seznambot", "dataforseobot", "serpstatbot", "megaindex",
)


@app.middleware("http")
async def block_bad_bots(request: Request, call_next):
    ua = (request.headers.get("user-agent") or "").lower()
    if ua:
        for bot_id in _BLOCKED_BOT_UAS:
            if bot_id in ua:
                return _PlainTextResponse(
                    "Forbidden — bot non autorizzato. Vedi robots.txt.",
                    status_code=403
                )
    return await call_next(request)


# ─── Cache-Control middleware per asset statici ─────────────────────────
# Browser cacha 1 anno gli asset sotto /static (CSS, JS, immagini, icone).
# I template usano cache-busting via querystring (?v=6) per forzare reload
# quando un file cambia: /static/css/style.css?v=7 è una URL diversa, refetch garantito.
# "immutable" dice al browser: non revalidare mai con If-Modified-Since (zero round-trip).
@app.middleware("http")
async def static_cache_headers(request: Request, call_next):
    response = await call_next(request)
    if request.url.path.startswith("/static/"):
        response.headers["Cache-Control"] = "public, max-age=31536000, immutable"
    return response


# ─── Perf logging middleware ────────────────────────────────────────────
# Logga durata e status di ogni request. Filtrabile su Render Logs con grep "[perf]".
# Format: [perf] METHOD /route status=200 dur=123ms ua=browser
# Per disattivare: set env var PERF_LOG=0 (default = attivo)
import time as _perf_time
import threading as _perf_threading
import re as _perf_re

_PERF_LOG_ENABLED = os.environ.get("PERF_LOG", "1") != "0"
_PERF_SLOW_MS = int(os.environ.get("PERF_SLOW_MS", "500"))  # marca [SLOW] sopra questa soglia
# Path da non loggare (statici, healthcheck, ecc. — riducono rumore)
_PERF_SKIP_PREFIXES = ("/static/", "/favicon", "/sw.js", "/manifest")

# Accumulator in-memory per /admin/perf-stats — resetta al restart processo.
# Per ogni "route pattern" (parametri normalizzati) tiene: count, total_ms,
# max_ms, ultimo_status. Cap totale 200 pattern per evitare memory bloat.
_PERF_STATS_MAX_PATTERNS = 200
_perf_stats: dict = {}
_perf_stats_lock = _perf_threading.Lock()


def _perf_normalize_path(path: str) -> str:
    """Sostituisce parametri variabili nei path per raggruppare statistiche.
    /film/27205 → /film/{id}, /come/inception → /come/{slug}"""
    # /film/{numero}, /serie/{numero}, /persona/{numero}
    path = _perf_re.sub(r"^(/film|/serie|/persona)/\d+", r"\1/{id}", path)
    # /come/{qualcosa}, /dove-vedere/{qualcosa} (non l'hub /dove-vedere/ stesso)
    path = _perf_re.sub(r"^(/come|/dove-vedere)/[^/]+$", r"\1/{slug}", path)
    return path


def _perf_record(path: str, dur_ms: int, status, ua_kind: str) -> None:
    norm = _perf_normalize_path(path)
    with _perf_stats_lock:
        if norm not in _perf_stats and len(_perf_stats) >= _PERF_STATS_MAX_PATTERNS:
            return  # cap raggiunto, non aggiungiamo nuovi pattern
        s = _perf_stats.setdefault(norm, {
            "count": 0, "total_ms": 0, "max_ms": 0, "slow_count": 0,
            "last_status": None, "bot_count": 0, "usr_count": 0,
        })
        s["count"] += 1
        s["total_ms"] += dur_ms
        if dur_ms > s["max_ms"]:
            s["max_ms"] = dur_ms
        if dur_ms >= _PERF_SLOW_MS:
            s["slow_count"] += 1
        s["last_status"] = status
        if ua_kind == "bot":
            s["bot_count"] += 1
        else:
            s["usr_count"] += 1


@app.middleware("http")
async def perf_logger(request: Request, call_next):
    if not _PERF_LOG_ENABLED:
        return await call_next(request)

    path = request.url.path
    if any(path.startswith(p) for p in _PERF_SKIP_PREFIXES):
        return await call_next(request)

    t0 = _perf_time.perf_counter()
    status = "?"
    try:
        response = await call_next(request)
        status = response.status_code
        return response
    except Exception:
        # Volutamente broad: marchiamo lo status come "EXC" per il log e
        # ri-sollieviamo - l'eccezione vera la gestisce FastAPI a valle.
        status = "EXC"
        raise
    finally:
        dur_ms = int((_perf_time.perf_counter() - t0) * 1000)
        slow_marker = " [SLOW]" if dur_ms >= _PERF_SLOW_MS else ""
        ua = (request.headers.get("user-agent") or "").lower()
        ua_kind = "bot" if any(p in ua for p in ("bot", "crawler", "spider", "googlebot")) else "usr"
        try:
            _perf_record(path, dur_ms, status, ua_kind)
        except Exception:
            # Volutamente broad: il logger non deve MAI poter rompere la
            # richiesta. Se _perf_record ha un bug, la pagina deve servire
            # comunque. Niente log qui per evitare ricorsione.
            pass
        print(f"[perf] {request.method} {path} status={status} dur={dur_ms}ms ua={ua_kind}{slow_marker}")


# ─── CONTATORE UTM LATO SERVER ──────────────────────────────────────────
# Perche' esiste: il volume delle campagne NON si puo' leggere da GA4.
# `loadGA4()` parte solo se il visitatore accetta i cookie, e il traffico a
# pagamento arriva dentro il browser interno di Instagram e Facebook, dove il
# localStorage spesso non persiste e il banner ricompare ogni volta. Misurato
# l'11/11: Meta consegnava 125 atterraggi al giorno sul sito e GA4 ne vedeva
# 6. La quota visibile era scesa dal 17% al 5% senza che il traffico calasse.
#
# ⚠️ QUESTO CONTATORE NON IDENTIFICA NESSUNO, ed e' esattamente il motivo per
# cui non ha bisogno del consenso: non salva IP, non salva user-agent, non
# salva utente, non legge e non scrive cookie. Salva solo QUANTI arrivi ha
# avuto una campagna in un giorno. Chi un domani fosse tentato di aggiungerci
# l'IP "per fare meglio" trasformerebbe uno strumento che non ha bisogno di
# consenso in uno che ne ha bisogno: non farlo.
#
# Per disattivare: UTM_COUNTER=0.
_UTM_ATTIVO = os.environ.get("UTM_COUNTER", "1") != "0"
_UTM_FLUSH_SECONDI = int(os.environ.get("UTM_FLUSH_SECONDI", "60"))
_UTM_MAX_CHIAVI = 500      # tetto di cardinalita' in memoria
_UTM_MAX_LUNGHEZZA = 64    # tetto per ogni singolo valore

# ⚠️ Un annuncio puo' atterrare SENZA utm e col solo identificativo del clic.
# E' una delle ipotesi aperte sul crollo di meta/cpc in GA4, ed e' il motivo
# per cui questi si contano a parte invece di ignorarli: se la riga "(fbclid)"
# cresce mentre "meta" resta a zero, la risposta e' li'.
_UTM_PARAMETRI_CLIC = ("fbclid", "gclid", "ttclid", "msclkid")

# Importato qui e non dentro la funzione: _sorgente_ai gira su ogni GET.
from urllib.parse import urlparse as _urlparse_ai

_UTM_DDL = """
CREATE TABLE IF NOT EXISTS utm_arrivi (
    giorno    TEXT    NOT NULL,
    sorgente  TEXT    NOT NULL,
    mezzo     TEXT    NOT NULL,
    campagna  TEXT    NOT NULL,
    contenuto TEXT    NOT NULL,
    arrivi    INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (giorno, sorgente, mezzo, campagna, contenuto)
)
"""

_utm_buffer: dict = {}
_utm_lock = _perf_threading.Lock()


def _utm_db():
    import sqlite3 as _sql
    return _sql.connect(
        os.environ.get("DATABASE_PATH") or "app/cosaguardo.db", timeout=10
    )


def _utm_pulisci(valore) -> str:
    """Normalizza un valore UTM. Vuoto -> stringa vuota."""
    v = (valore or "").strip().lower()[:_UTM_MAX_LUNGHEZZA]
    # Solo caratteri prevedibili: un utm_campaign arriva da fuori e puo'
    # contenere qualunque cosa, compresa roba messa li' per rompere qualcosa.
    return "".join(c if (c.isalnum() or c in "-_.+ ") else "_" for c in v).strip()


def _utm_chiave(request: Request):
    """(sorgente, mezzo, campagna, contenuto) se la richiesta porta un
    riferimento di campagna, altrimenti None."""
    if not request.url.query:
        return None
    q = request.query_params
    sorgente = _utm_pulisci(q.get("utm_source"))
    if sorgente:
        return (
            sorgente,
            _utm_pulisci(q.get("utm_medium")) or "(non impostato)",
            _utm_pulisci(q.get("utm_campaign")) or "(non impostato)",
            _utm_pulisci(q.get("utm_content")) or "(non impostato)",
        )
    # L'app apre il sito con ?src=..., senza utm_source. Senza questo ramo
    # ogni apertura dell'app passava inosservata: e' esattamente il numero
    # che e' venuto a mancare quando il Play Console ha smesso di fornire le
    # prime aperture ("Alcuni dati su Prime aperture su dispositivo al
    # momento non sono disponibili"). Stesso buffer, stessa tabella, stessa
    # pagina admin: /admin/utm-stats.
    #
    # ⚠️ DOPO il ramo utm_source, non prima. Un annuncio che porta a
    # /?src=app&utm_source=meta deve restare attribuito alla campagna: se
    # src vincesse, gli arrivi di Meta sparirebbero dentro quelli dell'app.
    #
    # ⚠️ Questa funzione decide anche che cosa NON va in cache di bordo (vedi
    # cloudflare_cache_headers). E' voluto: se la URL di apertura dell'app
    # restasse cachata a Cloudflare il server non vedrebbe le aperture e il
    # contatore segnerebbe 1 al giorno. La home non e' comunque in whitelist
    # di cache, quindi in pratica cambia solo per i link /film/{id}?src=ios.
    src = _utm_pulisci(q.get("src"))
    if src:
        return (src, "(src)", "(senza utm)", "(senza utm)")

    for par in _UTM_PARAMETRI_CLIC:
        if q.get(par):
            return (f"({par})", "(senza utm)", "(senza utm)", "(senza utm)")
    return None


# ─── Arrivi dagli assistenti AI ────────────────────────────────────────────
# ChatGPT, Perplexity, Claude e simili non mandano UTM: mandano un Referer.
# Finche' questo ramo non e' esistito, una visita arrivata da una risposta di
# ChatGPT finiva in "(direct) / (none)" insieme a chi digita l'indirizzo a
# mano — cioe' da nessuna parte. Stesso principio di "(fbclid)": contare il
# caso che non ti aspetti e' quello che poi risponde alla domanda.
#
# ⚠️ QUESTO CONTEGGIO E' UN PAVIMENTO, NON IL TOTALE.
# /film/{id}, /serie/{id} e le altre pagine in _CACHEABLE_PATH_PATTERNS
# stanno nella cache di bordo di Cloudflare, e il Referer NON entra nella
# chiave di cache: una visita su una scheda gia' calda viene servita dal
# bordo e non arriva mai fin qui. Dall'origine non e' aggiustabile — per gli
# annunci bastava tenere fuori dalla cache le URL con query string, qui non
# c'e' nessuna query string da cui accorgersene. Il numero si legge come
# minimo garantito e come andamento nel tempo, mai come conteggio esatto.
#
# ⚠️ Le chiavi sono HOST, non pezzi di stringa: un confronto "contiene
# chatgpt.com" accetterebbe anche chatgpt.com.esempio.it.
_AI_REFERER_HOST = {
    "chatgpt.com":          "chatgpt",
    "chat.openai.com":      "chatgpt",
    "openai.com":           "chatgpt",
    "perplexity.ai":        "perplexity",
    "claude.ai":            "claude",
    "gemini.google.com":    "gemini",
    "copilot.microsoft.com": "copilot",
    "grok.com":             "grok",
    "x.ai":                 "grok",
    "chat.mistral.ai":      "mistral",
    "you.com":              "you",
    "poe.com":              "poe",
}

# ⚠️ Solo famiglie, non percorsi interi. Sapere CHE COSA viene citato (quale
# film) sarebbe piu' interessante, ma moltiplicherebbe le chiavi per il
# numero di schede: _UTM_MAX_CHIAVI taglia a 500 e lo fa in silenzio. Con
# otto sezioni e dodici sorgenti il tetto non si tocca. Quando il canale
# avra' un volume leggibile si potra' allargare.
_AI_SEZIONI_NOTE = ("film", "serie", "persona", "sport", "dove-vedere")


def _ai_sezione(path: str) -> str:
    """La famiglia di pagine su cui l'assistente ha mandato la visita."""
    p = (path or "/").strip("/")
    if not p:
        return "(home)"
    prima = p.split("/", 1)[0].lower()
    if prima in _AI_SEZIONI_NOTE:
        return prima
    if prima.startswith("migliori-"):
        return "migliori"
    return "(altro)"


def _sorgente_ai(request: Request):
    """(sorgente, mezzo, campagna, contenuto) se la visita arriva da un
    assistente AI, altrimenti None.

    ⚠️ Va chiamata DOPO _utm_chiave, mai al posto suo. ChatGPT aggiunge da
    solo ?utm_source=chatgpt.com a parte dei link che cita: quelle visite
    sono gia' contate dal ramo utm_source, e contarle una seconda volta qui
    sarebbe peggio che non contarle, perche' il doppio non si vede.

    ⚠️ Non tocca la cache di bordo, al contrario di _utm_chiave. E' voluto:
    quella funzione decide anche che cosa non va in cache, e far dipendere il
    comportamento della cache da un header mandato dal browser aprirebbe un
    secondo effetto, invisibile dal nome della funzione.
    """
    ref = request.headers.get("referer") or request.headers.get("referrer")
    if not ref:
        return None
    try:
        host = (_urlparse_ai(ref).hostname or "").lower()
    except Exception:
        # Un Referer malformato non deve poter sollevare niente: qui siamo
        # dentro un contatore, e un contatore non rompe mai una pagina.
        return None
    if host.startswith("www."):
        host = host[4:]
    sorgente = _AI_REFERER_HOST.get(host)
    if not sorgente:
        return None
    return (sorgente, "(ai)", _ai_sezione(request.url.path), "(senza utm)")


def _utm_oggi() -> str:
    """Data di Roma, non UTC: i giorni devono combaciare con quelli di Meta."""
    try:
        from zoneinfo import ZoneInfo
        from datetime import datetime as _dt
        return _dt.now(ZoneInfo("Europe/Rome")).strftime("%Y-%m-%d")
    except Exception:
        from datetime import datetime as _dt
        return _dt.utcnow().strftime("%Y-%m-%d")


def _utm_registra(chiave) -> None:
    k = (_utm_oggi(),) + chiave
    with _utm_lock:
        if k not in _utm_buffer and len(_utm_buffer) >= _UTM_MAX_CHIAVI:
            return  # tetto raggiunto: meglio perdere una campagna ignota che la RAM
        _utm_buffer[k] = _utm_buffer.get(k, 0) + 1


def _utm_flush() -> int:
    """Scarica il buffer su disco. Ritorna quante righe ha scritto."""
    with _utm_lock:
        if not _utm_buffer:
            return 0
        da_scrivere = list(_utm_buffer.items())
        _utm_buffer.clear()
    try:
        conn = _utm_db()
        try:
            conn.execute(_UTM_DDL)
            conn.executemany(
                "INSERT INTO utm_arrivi "
                "(giorno, sorgente, mezzo, campagna, contenuto, arrivi) "
                "VALUES (?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(giorno, sorgente, mezzo, campagna, contenuto) "
                "DO UPDATE SET arrivi = arrivi + excluded.arrivi",
                [(g, so, me, ca, co, n) for (g, so, me, ca, co), n in da_scrivere],
            )
            conn.commit()
        finally:
            conn.close()
        return len(da_scrivere)
    except Exception as e:
        # ⚠️ I conteggi tornano nel buffer invece di sparire. Perderli in
        # silenzio darebbe un grafico che scende senza che nessuno sappia
        # perche' — cioe' lo stesso identico problema che questo contatore
        # esiste per risolvere.
        with _utm_lock:
            for k, n in da_scrivere:
                _utm_buffer[k] = _utm_buffer.get(k, 0) + n
        log.warning("utm_flush fallito, conteggi rimessi in coda: %s", e)
        return 0


def _utm_worker():
    import time as _t
    while True:
        _t.sleep(_UTM_FLUSH_SECONDI)
        try:
            _utm_flush()
        except Exception:
            pass


@app.on_event("startup")
def _utm_avvia():
    if not _UTM_ATTIVO:
        return
    try:
        conn = _utm_db()
        try:
            conn.execute(_UTM_DDL)
            conn.commit()
        finally:
            conn.close()
    except Exception as e:
        log.warning("utm: creazione tabella fallita: %s", e)
    import threading as _th
    _th.Thread(target=_utm_worker, daemon=True).start()
    log.info("utm: contatore avviato (flush ogni %ss)", _UTM_FLUSH_SECONDI)


@app.on_event("shutdown")
def _utm_chiudi():
    # ⚠️ Il processo si riavvia DA SOLO ogni AUTO_RESTART_HOURS (6 di default).
    # Senza questo si perderebbe fino a un minuto di conteggi quattro volte al
    # giorno, sempre alla stessa ora: un buco regolare che sembrerebbe un
    # andamento e non un difetto.
    try:
        n = _utm_flush()
        if n:
            log.info("utm: %d righe scaricate allo spegnimento", n)
    except Exception:
        pass


@app.middleware("http")
async def utm_counter(request: Request, call_next):
    if not _UTM_ATTIVO or request.method != "GET":
        return await call_next(request)

    chiave = _utm_chiave(request)
    if chiave is None:
        # L'ordine e' la regola: la campagna vince sempre sul referer.
        chiave = _sorgente_ai(request)
    response = await call_next(request)
    if chiave is None:
        return response

    try:
        # Solo pagine vere servite davvero. Un 403 del geo-guard o un asset
        # non sono un atterraggio.
        if response.status_code < 400 and not _is_bot(request):
            if "text/html" in (response.headers.get("content-type") or ""):
                _utm_registra(chiave)
    except Exception:
        # Volutamente broad: un contatore non deve MAI poter rompere la pagina.
        pass
    return response


# ─── HEAD → GET fallback middleware ──────────────────────────────────────
# UptimeRobot (free tier) e molti uptime checker mandano richieste HEAD per
# risparmiare banda. FastAPI di default non risponde alle HEAD su route @app.get
# e ritorna 405 Method Not Allowed → false positive "sito down".
#
# Questo middleware intercetta HEAD, lo trasforma temporaneamente in GET, esegue
# la route normalmente, poi rimuove il body dalla response (come da spec HTTP RFC
# 7231 §4.3.2: HEAD identical to GET except server MUST NOT return body).
#
# Vantaggi vs alternative:
#  - app.api_route(methods=["GET","HEAD"]): andrebbe applicato a ogni @app.get,
#    questo invece copre TUTTE le route in un colpo solo e quelle future.
#  - Endpoint /healthz dedicato: monitora "server vivo" ma non i tempi reali
#    delle pagine, che è quello che ci interessa.
#
# Aggiunto in ULTIMO (= eseguito PER PRIMO, ordine LIFO dei middleware FastAPI)
# così la trasformazione avviene prima del routing e prima del perf_logger →
# il perf log mostra correttamente "HEAD /" senza confusione di metodo.
@app.middleware("http")
async def head_to_get_fallback(request: Request, call_next):
    if request.method != "HEAD":
        return await call_next(request)

    # Trasforma HEAD → GET clonando lo scope ASGI con method patchato.
    # Non muto request.scope direttamente: alcune downstream library lo
    # leggono e cacheano, meglio dare un nuovo dict.
    request.scope["method"] = "GET"
    response = await call_next(request)
    # Per HEAD la spec richiede header completi ma body vuoto.
    # FastAPI Response sottoscrive lo standard: se il content-length era N,
    # restituiamo lo stesso header ma stream vuoto.
    # Implementazione: creiamo una Response identica con body=b"".
    from starlette.responses import Response as _StarletteResponse
    return _StarletteResponse(
        content=b"",
        status_code=response.status_code,
        headers=dict(response.headers),
        media_type=response.media_type,
    )


# ─── Cloudflare cache-ability per pagine pubbliche (07/06/2026) ────────────
# SessionMiddleware di Starlette aggiunge `Vary: Cookie` ad OGNI response,
# anche su pagine pubbliche statiche. Conseguenza: Cloudflare rifiuta di
# cachare (cf-cache-status: DYNAMIC) perché significherebbe cachare versioni
# diverse per ogni cookie value possibile. Su Free plan non abbiamo cookie
# key features per gestire questo bypass nativamente.
#
# Soluzione: su URL pubbliche statiche, rimuoviamo `Vary: Cookie` dalla
# response (lasciando intatti gli altri vary come Accept-Encoding). In più
# emettiamo esplicito Cache-Control per dire a Cloudflare di cachare.
#
# IMPORTANTE: queste pagine possono essere viste sia da utenti loggati che
# anonimi. Per piano Free Cloudflare, accettiamo che utenti loggati vedano
# la versione "anonima" cachata (es. navbar mostra "Accedi" invece di
# "Profilo" per max 4h edge / 2h browser). Trade-off scelto consapevolmente
# (Opzione A) per massimizzare risparmio banda Render.
#
# Path NON inclusi (continuano ad avere Vary: Cookie → DYNAMIC su Cloudflare):
# /, /scopri*, /admin/*, /api/*, /login*, /register*, /logout*, /profile*,
# /raccolta*, /come/*, e altri endpoint dinamici/personalizzati.
import re as _re_cache
_CACHEABLE_PATH_PATTERNS = [
    _re_cache.compile(r"^/migliori-"),         # /migliori-thriller-su-netflix, ecc.
    _re_cache.compile(r"^/dove-vedere(/|$)"),  # /dove-vedere e /dove-vedere/{slug}
    _re_cache.compile(r"^/film/\d+"),          # /film/{tmdb_id}
    _re_cache.compile(r"^/serie/\d+"),         # /serie/{tmdb_id}
    _re_cache.compile(r"^/persona/\d+"),       # /persona/{tmdb_id}
    _re_cache.compile(r"^/come-funziona$"),
    _re_cache.compile(r"^/sport(/[a-z0-9-]+)?$"),   # sezione sport    # /come-funziona (statica)
]


def _is_cacheable_path(path: str) -> bool:
    """Ritorna True se il path è in whitelist Cloudflare cache aggressive."""
    if not path:
        return False
    for pattern in _CACHEABLE_PATH_PATTERNS:
        if pattern.match(path):
            return True
    return False


@app.middleware("http")
async def cloudflare_cache_headers(request: Request, call_next):
    """
    Su URL pubbliche statiche, rimuove `Vary: Cookie` ed emette
    Cache-Control esplicito per permettere a Cloudflare di cachare.
    Esegue dopo la response, modificando solo gli header.
    """
    response = await call_next(request)

    # Solo GET (POST/PUT/DELETE mai cachabili)
    if request.method != "GET":
        return response

    # ⚠️ Gli atterraggi con UTM o identificativo di clic NON vanno in cache
    # di bordo. Cloudflare tiene la query string dentro la chiave di cache, e
    # l'URL di un annuncio e' lo STESSO per tutti quelli che ci cliccano:
    # dopo il primo arrivo la pagina uscirebbe dal bordo, il server non la
    # vedrebbe piu' e il contatore conterebbe 1 al giorno per campagna.
    # Sono ~125 atterraggi al giorno, cioe' niente in termini di banda.
    if _utm_chiave(request) is not None:
        return response

    # Solo se path è in whitelist cachable
    if not _is_cacheable_path(request.url.path):
        return response

    # Solo response di successo (200/304/etc); errori non cachiamo
    if response.status_code not in (200, 304):
        return response

    # ⚠️ Mai su una pagina costruita per un utente loggato.
    #
    # /film/{id} e /serie/{id} sono in whitelist, ma il loro contenuto NON e'
    # uguale per tutti: i bottoni dicono "Aggiungi ai preferiti" oppure "Nei
    # preferiti" a seconda di chi guarda. Qui sotto si toglie `Vary: Cookie` e
    # si dichiara `public, max-age=7200`: senza questo controllo, la copia
    # generata per chi e' loggato finisce nella cache del browser e gli viene
    # riservita per due ore anche dopo il logout — e, se Cloudflare un giorno
    # onorasse quegli header, verrebbe servita a chiunque.
    #
    # Costato un'ora il 04/12/2026: una scheda film letta da anonimo mostrava
    # i bottoni e tutte le altre no. Sembrava dipendere dal film. Era la copia
    # da loggato di quella pagina, rimasta nella cache del browser.
    if request.session.get("user_id"):
        return response

    # Rimuovi `Cookie` dal header `Vary` lasciando intatti gli altri valori.
    # Es: "Cookie, Accept-Encoding" → "Accept-Encoding"
    vary_header = response.headers.get("vary", "")
    if vary_header:
        # Split su virgola, strip spazi, escludi Cookie (case-insensitive)
        new_vary_parts = [
            v.strip() for v in vary_header.split(",")
            if v.strip().lower() != "cookie"
        ]
        if new_vary_parts:
            response.headers["vary"] = ", ".join(new_vary_parts)
        else:
            # Se Cookie era l'unico valore, rimuovi del tutto l'header
            try:
                del response.headers["vary"]
            except KeyError:
                pass

    # Cache-Control esplicito per Cloudflare e browser.
    # public        = ok cachare anche da proxy condivisi
    # max-age=7200  = browser cacha 2h (allineato a Browser TTL Cloudflare)
    # s-maxage=14400 = CDN cacha 4h (allineato a Edge TTL Cloudflare)
    response.headers["cache-control"] = "public, max-age=7200, s-maxage=14400"

    return response


init_db()
init_push_db()   # tabella push_subscriptions per le notifiche web push

app.mount(
    "/static",
    StaticFiles(directory=os.path.join(os.path.dirname(__file__), "static")),
    name="static",
)
templates = Jinja2Templates(directory=os.path.join(os.path.dirname(__file__), "templates"))

# Inietta is_logged_in in ogni template automaticamente
_original_TemplateResponse = templates.TemplateResponse

def _patched_TemplateResponse(*args, **kwargs):
    # Supporta sia chiamata positional che keyword
    if args and isinstance(args[0], str):
        name, context = args[0], args[1] if len(args) > 1 else kwargs.get("context", {})
        request = context.get("request")
    else:
        request = kwargs.get("request") or (args[0] if args else None)
        name = kwargs.get("name") or (args[1] if len(args) > 1 else "")
        context = kwargs.get("context", {})

    if request and "is_logged_in" not in context:
        context["is_logged_in"] = bool(request.session.get("user_id"))
    if request and "user_email" not in context:
        context["user_email"] = request.session.get("user_email", "")

    # Registra un "giorno attivo" per l'utente loggato (per le colonne visite in
    # /admin/utenti). Scatta solo sulle render di pagina (= visite reali, non
    # asset/API) e al massimo 1 volta al giorno per sessione: il DB viene toccato
    # ~1 volta/giorno per utente, non a ogni richiesta. Silenzioso: non deve mai
    # rompere una render.
    # Origine della visita, da attribuire alla registrazione quando arrivera'.
    # Va catturata QUI e tenuta in sessione: fra il primo accesso e la
    # registrazione possono passare giorni, e al momento dell'iscrizione il
    # parametro nell'URL non c'e' piu'.
    # ⚠️ Si scrive solo se il campo e' ancora vuoto: conta la PRIMA origine,
    # quella che ha portato la persona. Se uno arriva dall'app, torna dal sito
    # e poi si registra, il merito e' dell'app.
    if request:
        try:
            if not request.session.get("cg_signup_source"):
                _q = request.query_params
                _src = (_q.get("src") or _q.get("utm_source") or "").strip().lower()[:60]
                if _src:
                    request.session["cg_signup_source"] = _src
        except Exception:
            pass

    if request:
        try:
            _uid = request.session.get("user_id")
            if _uid:
                from datetime import datetime, timezone
                _today = datetime.now(timezone.utc).date().isoformat()
                if request.session.get("cg_activity_day") != _today:
                    from app.db import record_user_activity
                    record_user_activity(_uid)
                    request.session["cg_activity_day"] = _today
        except Exception:
            pass

    return _original_TemplateResponse(*args, **kwargs)

templates.TemplateResponse = _patched_TemplateResponse


# ─── Custom 404 handler ──────────────────────────────────────────────────
# FastAPI di default risponde con JSON {"detail": "Not Found"} per i 404.
# Sostituisce la risposta JSON con la pagina 404 brandizzata, mantenendo
# JSON solo per le route API (path che iniziano con /api/ o richieste con
# Accept: application/json).
@app.exception_handler(StarletteHTTPException)
async def custom_http_exception_handler(request: Request, exc: StarletteHTTPException):
    if exc.status_code == 404:
        # API e fetch JSON: mantieni risposta JSON
        accept = request.headers.get("accept", "")
        if request.url.path.startswith("/api/") or "application/json" in accept:
            return JSONResponse(
                status_code=404,
                content={"detail": exc.detail or "Not Found"},
            )
        # Browser navigation: pagina HTML brandizzata
        return templates.TemplateResponse(
            request=request,
            name="404.html",
            context={"request": request},
            status_code=404,
        )
    # Tutti gli altri status code (401, 403, 500, etc.) -> comportamento default
    return JSONResponse(
        status_code=exc.status_code,
        content={"detail": exc.detail},
    )


# Parentesi che NON sono titoli alternativi ma marcatori di disambiguazione.
# Senza questo filtro "The Office (US)" diventava "US" e il motore consigli
# cercava la serie piu' simile a quella stringa, restituendo "This Is Us".
# La regola originale nasce da MovieLens, dove la parentesi finale contiene
# il titolo italiano ("Life Is Beautiful (La vita è bella)") e preferirla e'
# corretto; sui titoli TMDb invece le parentesi distinguono le versioni.
_PAREN_MARKERS = {
    # paesi e aree
    "us", "usa", "u.s.", "u.s.a.", "uk", "u.k.", "gb", "it", "ita", "italia",
    "italy", "fr", "france", "francia", "de", "germany", "germania", "es",
    "spain", "spagna", "au", "australia", "ca", "canada", "nz", "jp", "japan",
    "giappone", "kr", "korea", "corea", "in", "india", "br", "brazil",
    "brasile", "mx", "mexico", "messico", "se", "no", "dk", "fi", "nl", "be",
    "ch", "at", "ie", "za", "ar", "cl", "co", "tr", "ru", "cn", "china",
    "hk", "tw", "ph", "th", "vn", "id", "my", "sg", "pt", "pl", "cz", "hu",
    "ro", "gr", "il", "eg",
    # tipo di opera
    "tv", "tv series", "tv show", "serie", "serie tv", "series", "miniserie",
    "miniseries", "mini series", "film", "movie", "video", "short",
    "cortometraggio", "corto", "documentario", "documentary", "doc", "anime",
    "manga", "ova", "special", "speciale", "pilot", "unaired", "web series",
    # versioni
    "remake", "reboot", "original", "originale", "classic", "classico",
    "nuova serie", "new series", "reimagining", "uncut", "extended",
    "director's cut", "directors cut", "versione estesa",
}


def _is_disambiguation_marker(paren: str) -> bool:
    """
    True se il contenuto della parentesi serve a distinguere una versione,
    non a fornire un titolo alternativo.

    Criteri:
      1. compare nella lista dei marcatori noti
      2. e' una sigla in maiuscolo di 1-2 parole (US, UK, BBC, HBO, NBC...):
         un titolo localizzato ha sempre qualche minuscola
      3. non contiene lettere (numeri, trattini, simboli)
    """
    p = (paren or "").strip()
    if not p:
        return True
    if p.lower().strip(". ") in _PAREN_MARKERS:
        return True
    if not any(c.isalpha() for c in p):
        return True
    # Tutto maiuscolo e corto -> sigla, non un titolo
    letters = [c for c in p if c.isalpha()]
    if letters and all(c.isupper() for c in letters) and len(p.split()) <= 2:
        return True
    return False


def prettify_title(title: str) -> str:
    """
    Pulisce i titoli stile MovieLens, gestendo:
    - articoli in coda: 'Matrix, The' → 'The Matrix'
    - alias 'a.k.a.': rimossi
    - titoli localizzati IT in parentesi: preferiti se presenti
    - anno '(YYYY)' finale: rimosso
    """
    if not title:
        return title

    import re
    t = title.strip()

    # 1. Rimuovi anno finale "(YYYY)"
    t = re.sub(r"\s*\(\d{4}\)\s*$", "", t)

    # 2. Estrai tutte le parentesi alla fine, una alla volta da destra a sinistra
    parens_at_end = []
    while True:
        m = re.search(r"\s*\(([^()]+)\)\s*$", t)
        if not m:
            break
        parens_at_end.insert(0, m.group(1).strip())
        t = t[: m.start()].rstrip()

    main_title = t

    # 3. Filtra le parentesi: scarta a.k.a., anni e marcatori di disambiguazione
    candidates_loc = []
    for paren in parens_at_end:
        if re.match(r"a\.?k\.?a\.?\b", paren, flags=re.IGNORECASE):
            continue
        if re.fullmatch(r"\d{4}(\s*[-–]\s*\d{4})?", paren):
            continue
        if _is_disambiguation_marker(paren):
            continue
        candidates_loc.append(paren)

    # 4. Se c'è un titolo localizzato, preferiscilo (in MovieLens è sempre l'ultima paren)
    if candidates_loc:
        chosen = candidates_loc[-1]
        if any(c.isalpha() for c in chosen):
            main_title = chosen

    # 5. Articolo in coda: "Matrix, The" → "The Matrix"
    suffixes = [", The", ", A", ", An", ", La", ", Le", ", Les", ", Il", ", Lo", ", L'", ", Gli", ", Una", ", Un"]
    for suffix in suffixes:
        if main_title.endswith(suffix):
            base = main_title[: -len(suffix)].strip()
            article = suffix[2:].strip()
            main_title = f"{article} {base}"
            break

    return main_title.strip()



# ─── Cache strips /scopri (TTL 2 ore) ────────────────────────────────────
_strips_cache: dict = {}  # {tipo: {"data": [...], "ts": float}}
_STRIPS_TTL = 7200


def get_strips_cached(tipo: str) -> list:
    now   = _time.time()
    entry = _strips_cache.get(tipo)
    if entry and (now - entry["ts"]) < _STRIPS_TTL:
        return entry["data"]
    fresh = get_scopri_strips(tipo=tipo)
    if fresh:
        _strips_cache[tipo] = {"data": fresh, "ts": now}
    return fresh or (entry["data"] if entry else [])
# ──────────────────────────────────────────────────────────────────────────

# ─── Cache RSS news (TTL 1 ora) ───────────────────────────────────────────
_news_cache: dict = {"data": None, "ts": 0.0}
_NEWS_TTL = 1800  # 30 minuti


def get_news_cached(limit: int = 8) -> list:
    now = _time.time()
    if _news_cache["data"] is not None and (now - _news_cache["ts"]) < _NEWS_TTL:
        return _news_cache["data"]
    fresh = get_cinema_news(limit=limit)
    if fresh:
        _news_cache["data"] = fresh
        _news_cache["ts"] = now
    return fresh or _news_cache.get("data") or []
# ──────────────────────────────────────────────────────────────────────────

@app.get("/")
def home(request: Request):
    trending = get_trending_cached(limit=12)
    user_id  = request.session.get("user_id")
    cinema   = get_cinema_cached()

    # ─── Phase 2: detection nuove stagioni → banner novità ───────────────
    # La strip "Continua a guardare" è stata RIMOSSA dalla home (era ridondante
    # per chi torna spesso). Restano: il banner novità (alto-valore: appare
    # solo quando c'è qualcosa di nuovo da segnalare) e la pagina dedicata
    # /la-mia-raccolta che è il vero hub del tracking.
    new_seasons_alert = []
    if user_id:
        try:
            _, new_seasons_alert = _build_home_tracking_data(user_id)
        except Exception as e:
            log.warning("home: tracking enrichment fallita uid=%s: %s", user_id, e)

        # Prefetch daily_recommendations in background per il futuro click su /profilo.
        # Se già in cache (o già inflight) il prefetch è no-op. Non blocca la home.
        try:
            _prefetch_daily_recs_async(user_id)
        except Exception as e:
            log.debug("home: prefetch daily_recs fallita uid=%s: %s", user_id, e)

    return templates.TemplateResponse(
        request=request,
        name="index.html",
        context={
            "request": request,
            "trending": trending,
            "is_logged_in": bool(user_id),
            "now_playing": cinema.get("now_playing") or [],
            "upcoming": cinema.get("upcoming") or [],
            "top_rated": get_toprated_cached(limit=10),
            "news": get_news_cached(limit=8),
            "new_seasons_alert":   new_seasons_alert,
            # Carosello sport. Legge dalla cache gia' in memoria
            # (_sport_competizioni), quindi non aggiunge I/O alla home.
            "sport_home": _sport_home_card(),
        },
    )


# ─── Phase 2: detection nuove stagioni ──────────────────────────────────
# series_seasons_cache mantiene per ogni tmdb_id lo snapshot TMDb di
# total_seasons + status + last_air_date. Refresh lazy 24h (cache stale →
# refresh in background, ritorniamo subito i dati vecchi). Cache miss →
# fetch sincrono (la prima volta che vediamo una serie tracciata).
_SEASONS_CACHE_TTL_SECONDS = 86400  # 24h
_seasons_refresh_lock = _perf_threading.Lock()
_seasons_refresh_inflight = set()  # tmdb_id già in refresh, evita duplicati


def _fetch_seasons_from_tmdb(tmdb_id: int) -> dict | None:
    """Hit TMDb via get_detail_tv (estesa con status + last_air_date) e
    salva in cache. Ritorna dict {total_seasons, status, last_air_date, title}
    o None se il fetch fallisce."""
    try:
        d = get_detail_tv(tmdb_id)
        if not d or not d.get("title"):
            return None
        info = {
            "title":         d.get("title", ""),
            "total_seasons": d.get("seasons", 0) or 0,
            "status":        d.get("status", "") or "",
            "last_air_date": d.get("last_air_date", "") or "",
        }
        upsert_series_seasons_cache(
            tmdb_id=tmdb_id,
            title=info["title"],
            total_seasons=info["total_seasons"],
            status=info["status"],
            last_air_date=info["last_air_date"],
        )
        return info
    except Exception as e:
        log.warning("_fetch_seasons_from_tmdb: tmdb_id=%s: %s", tmdb_id, e)
        return None


def _refresh_seasons_in_background(tmdb_id: int):
    """Avvia un thread daemon che fa il refresh. De-dup: se per quel tmdb_id
    c'è già un refresh in corso, no-op."""
    with _seasons_refresh_lock:
        if tmdb_id in _seasons_refresh_inflight:
            return
        _seasons_refresh_inflight.add(tmdb_id)

    def _worker():
        try:
            _fetch_seasons_from_tmdb(tmdb_id)
        finally:
            with _seasons_refresh_lock:
                _seasons_refresh_inflight.discard(tmdb_id)

    t = _perf_threading.Thread(target=_worker, daemon=True)
    t.start()


def _is_seasons_cache_stale(cached_at_str: str) -> bool:
    """cached_at è 'YYYY-MM-DD HH:MM:SS' (sqlite). True se > 24h fa."""
    if not cached_at_str:
        return True
    try:
        cached_dt = datetime.strptime(cached_at_str, "%Y-%m-%d %H:%M:%S")
        return (datetime.utcnow() - cached_dt).total_seconds() > _SEASONS_CACHE_TTL_SECONDS
    except (ValueError, TypeError):
        return True


def _build_home_tracking_data(user_id: int):
    """Ritorna (continua_a_guardare, new_seasons_alert).
    - continua_a_guardare: list serie watching+watchlist (max 12), arricchita
      con flag has_new_season per le card.
    - new_seasons_alert: subset delle serie watching con nuove stagioni
      disponibili (max 5, per il banner home).
    """
    # 1. Fetch tracking dell'utente (watching + watchlist, ordinato per recency)
    watching  = [dict(r) for r in list_series_tracking(user_id, "watching")]
    watchlist = [dict(r) for r in list_series_tracking(user_id, "watchlist")]
    # Continua a guardare = watching prima (in corso), poi watchlist (da iniziare)
    continua = (watching + watchlist)[:12]
    if not continua:
        return [], []

    # 2. Batch lookup cache per i tmdb_id presenti
    tmdb_ids = [s["tmdb_id"] for s in continua]
    cache_map = get_series_seasons_cache_batch(tmdb_ids)

    # 3. Per ognuna: determina freschezza, eventuale fetch sincrono o bg refresh
    needs_sync_fetch = []
    for s in continua:
        tid = s["tmdb_id"]
        cached = cache_map.get(tid)
        if cached is None:
            # Cache miss → fetch sincrono (mai vista prima, raro)
            needs_sync_fetch.append(tid)
        elif _is_seasons_cache_stale(cached["cached_at"]):
            # Stale → ritorniamo cached, refresh in background (zero blocco home)
            _refresh_seasons_in_background(tid)
            # `cached` resta valido per questo render

    # Cache miss sincrono in parallelo (max 4 alla volta per non bloccare troppo)
    if needs_sync_fetch:
        from concurrent.futures import ThreadPoolExecutor, as_completed
        with ThreadPoolExecutor(max_workers=4) as ex:
            futures = {ex.submit(_fetch_seasons_from_tmdb, tid): tid for tid in needs_sync_fetch}
            for fut in as_completed(futures):
                tid = futures[fut]
                try:
                    info = fut.result()
                    if info:
                        # aggiorna cache_map con il dato appena fetchato
                        cache_map[tid] = {
                            "tmdb_id": tid,
                            "title": info["title"],
                            "total_seasons": info["total_seasons"],
                            "status": info["status"],
                            "last_air_date": info["last_air_date"],
                            "cached_at": datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"),
                        }
                except Exception as e:
                    log.debug("home: fetch seasons miss tmdb_id=%s: %s", tid, e)

    # 4. Arricchisci ogni serie con has_new_season e calcola alert banner
    alerts = []
    for s in continua:
        tid = s["tmdb_id"]
        cached = cache_map.get(tid)
        if not cached:
            s["has_new_season"] = False
            s["latest_total_seasons"] = s.get("total_seasons_at_save") or 0
            continue
        # Accesso sicuro che funziona sia con sqlite3.Row sia con dict
        try:
            latest = cached["total_seasons"] if hasattr(cached, "keys") else cached.get("total_seasons", 0)
        except (KeyError, TypeError):
            latest = 0
        latest = int(latest or 0)
        snapshot = int(s.get("total_seasons_at_save") or 0)
        has_new = (s.get("status") == "watching") and (latest > snapshot > 0)
        s["has_new_season"]      = has_new
        s["latest_total_seasons"] = latest

        # Alert solo per le serie watching: queste interessano l'utente "in corso"
        if has_new:
            alerts.append({
                "tmdb_id":   tid,
                "title":     s["title"],
                "poster_url": s.get("poster_url", ""),
                "current_season":      s.get("current_season"),
                "latest_total_seasons": latest,
                "snapshot_seasons":    snapshot,
            })

    # Limita banner a 5 (UI compatta)
    return continua, alerts[:5]


# ─── Prefetch daily_recommendations in background ──────────────────────
# build_dashboard_recommendations è la chiamata più lenta del route /profilo
# (~30-60s alla prima visita del giorno per utente con history ricca, perché
# fa TMDb fetch per arricchire poster + generazione consigli). Le visite
# successive leggono dalla cache daily_recommendations in DB (~3s totali).
#
# Strategia:
# 1. Trigger del prefetch dalla home e dal login (= prima del profilo)
# 2. Dedup via dict user_id → threading.Event: se già in corso, non duplichiamo
# 3. Il route /profilo, se trova prefetch in corso, ATTENDE sull'Event invece
#    di lanciare un calcolo parallelo. Quando il prefetch finisce, set() sblocca.
_dashboard_recs_lock = _perf_threading.Lock()
_dashboard_recs_inflight = {}  # user_id -> Event (signaled quando calcolo finisce)


def _prefetch_daily_recs_async(user_id: int):
    """Avvia thread daemon che calcola e salva daily_recommendations per oggi.
    Idempotente: se già in inflight o già in cache, no-op. Sicuro chiamarlo
    da qualsiasi route. Non blocca mai."""
    today = datetime.now().strftime("%Y-%m-%d")

    with _dashboard_recs_lock:
        if user_id in _dashboard_recs_inflight:
            return  # già in corso, lascia che finisca
        try:
            existing = get_daily_recommendations(user_id, today)
            if existing and len(existing) > 0:
                return  # già in cache, niente da fare
        except Exception as e:
            log.debug("_prefetch_daily_recs_async: lookup fallita uid=%s: %s", user_id, e)
            return
        # Crea event per far attendere chi vuole sapere quando finisce
        ev = _perf_threading.Event()
        _dashboard_recs_inflight[user_id] = ev

    def _worker():
        try:
            t0 = datetime.now()
            searches = get_searches_by_user(user_id, limit=10)
            liked = [dict(r) for r in get_liked_states_by_user(user_id)]
            taste = build_taste_profile(searches)
            recs = build_dashboard_recommendations(
                user_id=user_id,
                searches=searches,
                liked_titles=liked,
                taste_profile=taste,
            )
            if recs:
                save_daily_recommendations(user_id, today, recs)
                elapsed = (datetime.now() - t0).total_seconds()
                log.info("_prefetch_daily_recs_async: completed uid=%s in %.1fs (%d items)",
                         user_id, elapsed, len(recs))
        except Exception as e:
            log.warning("_prefetch_daily_recs_async: build fallita uid=%s: %s", user_id, e)
        finally:
            with _dashboard_recs_lock:
                _dashboard_recs_inflight.pop(user_id, None)
            ev.set()  # sblocca eventuali waiters anche su fallimento

    t = _perf_threading.Thread(target=_worker, daemon=True)
    t.start()


def _wait_for_daily_recs(user_id: int, timeout: float = 90.0) -> bool:
    """Se un prefetch è in corso per user_id, blocca finché non finisce
    (o timeout). Ritorna True se completato/non necessario, False su timeout.
    Usato dal route /profilo per evitare di lanciare calcolo parallelo."""
    with _dashboard_recs_lock:
        ev = _dashboard_recs_inflight.get(user_id)
    if ev is None:
        return True  # non in corso, niente da aspettare
    return ev.wait(timeout=timeout)


@app.get("/cinema-news", response_class=JSONResponse)
def cinema_news():
    """
    Dati cinema aggiornati: film in sala + prossime uscite (IT).
    Cached 6h lato server, può essere richiamato dal frontend.
    """
    cinema = get_cinema_cached()
    return {
        "now_playing": cinema.get("now_playing") or [],
        "upcoming":    cinema.get("upcoming") or [],
    }

@app.get("/home-platforms", response_class=JSONResponse)
def home_platforms():
    """
    Striscia loghi piattaforme streaming per la home.
    10 provider TMDb principali per il pubblico italiano.
    Cache server-side 30 giorni (loghi cambiano raramente).
    """
    from core.recommendation_api import get_home_platforms
    return get_home_platforms()


@app.get("/home-picks", response_class=JSONResponse)
def home_picks(request: Request):
    """
    Consigli personalizzati per la home — calcolati una volta al giorno e salvati in DB.
    Prima chiamata del giorno: ~2-3s. Tutte le successive: istantanee (lettura DB).

    Gate "minimum signals": ritorna [] se l'utente ha meno di 2 segnali totali
    (searches + liked). Sotto questa soglia i consigli sarebbero generici, e una
    sezione "Scelti per te" generica è peggio di nessuna sezione (perde fiducia
    nell'algoritmo). Il frontend nasconde automaticamente la sezione se vuota.
    """
    user_id = request.session.get("user_id")
    if not user_id:
        from fastapi.responses import JSONResponse as _JSONResponse
        return _JSONResponse(status_code=401, content={"error": "not_logged_in"})

    today = datetime.now().strftime("%Y-%m-%d")

    # 1. Prova a leggere dal DB (già calcolato oggi)
    cached = get_home_picks(user_id, today)
    if cached:
        return cached

    # 2. Prima chiamata del giorno — calcola, ma prima check signals
    searches     = get_searches_by_user(user_id, limit=10)
    liked_titles = [dict(row) for row in get_liked_states_by_user(user_id)]

    # Gate: niente picks per utenti senza segnali. Almeno 2 ricerche o 2 liked
    # totali. Soglia bassa di proposito (non vogliamo escludere chi è agli inizi,
    # ma vogliamo evitare l'utente che si è appena registrato 30 secondi fa).
    if (len(searches) + len(liked_titles)) < 2:
        log.debug("home_picks: signal threshold non raggiunto uid=%s "
                  "(searches=%d liked=%d)", user_id, len(searches), len(liked_titles))
        return []

    from concurrent.futures import ThreadPoolExecutor, as_completed

    # Poster in parallelo
    def fetch_poster(item):
        if item["content_type"] == "movie":
            info = get_movie_tmdb_info(item["title"])
            item["poster_url"] = info.get("poster_url", "") if info else ""
            item["tmdb_id"]    = info.get("tmdb_id") if info else None
        else:
            tv = find_tv_by_title(item["title"])
            if tv and tv.get("poster_path"):
                item["poster_url"] = f"https://image.tmdb.org/t/p/w342{tv['poster_path']}"
                item["tmdb_id"]    = tv.get("id") or tv.get("tv_id")
            else:
                item["poster_url"] = ""
                item["tmdb_id"]    = None
        return item

    needs = [i for i in liked_titles if not i.get("poster_url")]
    if needs:
        with ThreadPoolExecutor(max_workers=8) as ex:
            for fut in as_completed({ex.submit(fetch_poster, i): i for i in needs}):
                try:
                    fut.result()
                except Exception as e:
                    # Un poster mancante in un batch è normale (TMDb timeout,
                    # titolo non in catalogo): logga DEBUG, non rompere la lista.
                    log.debug("home-picks: fetch_poster fallita: %s", e)

    picks = build_dashboard_recommendations(
        user_id=user_id,
        searches=searches,
        liked_titles=liked_titles,
        per_type_pool=18,
        final_count=12,
    )

    # 3. Salva in DB per tutto il resto della giornata
    if picks:
        save_home_picks(user_id, today, picks)

    return picks


@app.get("/login", response_class=HTMLResponse)
def login_page(request: Request):
    if request.session.get("user_id"):
        return RedirectResponse(url="/profilo", status_code=303)

    return templates.TemplateResponse(
        request=request,
        name="login.html",
        context={
            "request": request,
            "error": None
        },
    )

def _data_massima_nascita() -> str:
    """La data di nascita piu' recente compatibile con i 16 anni richiesti.

    ⚠️ Esiste perche' i moduli web calcolavano quel limite per ANNO, con un
    valore scritto a mano nel template (`max="2009-12-31"`). Scritto nel 2025
    era giusto; nel 2026 blocca nel browser chiunque sia nato nel 2010, cioe'
    **i sedicenni veri**, e la finestra di persone respinte cresce di un anno
    ogni anno senza che nessuno tocchi niente. Un limite di eta' si calcola,
    non si scrive.

    ⚠️ E' solo l'aiuto del modulo: la regola vera resta la verifica lato
    server, che e' l'unica che conta e che nessun browser puo' aggirare. Per
    questo, se qualcosa qui andasse storto, e' meglio nessun limite che un
    limite sbagliato: un `max` troppo stretto respinge persone che hanno
    diritto a registrarsi, e lo fa senza nemmeno un messaggio.
    """
    from datetime import date
    oggi = date.today()
    try:
        return oggi.replace(year=oggi.year - 16).isoformat()
    except ValueError:
        # 29 febbraio di un anno bisestile il cui -16 non lo e'. Si arretra al
        # 28: stessa scelta che fa il confronto lato server, che per un nato
        # il 29 febbraio non considera compiuti i 16 anni fino al giorno dopo.
        return oggi.replace(year=oggi.year - 16, day=28).isoformat()


@app.get("/register", response_class=HTMLResponse)
def register_page(request: Request):
    if request.session.get("user_id"):
        return RedirectResponse(url="/profilo", status_code=303)

    return templates.TemplateResponse(
        request=request,
        name="register.html",
        context={
            "request": request,
            "error": None,
            "email": "",
            # ⚠️ Mancava. Senza, il template usava il `max` scritto a mano e
            # il modulo rifiutava i sedicenni nati nell'anno in corso meno 16.
            "data_max_nascita": _data_massima_nascita(),
        },
    )

@app.get("/dashboard", response_class=HTMLResponse)
def dashboard(request: Request):
    """Legacy redirect — ora tutto è in /profilo."""
    # Onboarding pendente (account Google senza consensi): niente area
    # utente finche' non passa da /completa-profilo.
    _r = _redirect_se_onboarding_pendente(request)
    if _r:
        return _r
    user_id = request.session.get("user_id")
    if not user_id:
        return RedirectResponse(url="/login", status_code=303)
    return RedirectResponse(url="/profilo", status_code=302)


@app.post("/register", response_class=HTMLResponse)
def register_submit(
    request: Request,
    email: str = Form(...),
    password: str = Form(...),
    confirm_password: str = Form(...),
    first_name: str = Form(default=""),
    last_name: str = Form(default=""),
    birth_date: str = Form(default=""),
    accept_privacy: str = Form(default=""),
    accept_terms: str = Form(default=""),
    accept_age: str = Form(default=""),
    content_pref: str = Form(default="both"),
    platforms: list = Form(default=[]),
):
    import re
    email = email.strip().lower()

    def err(msg):
        return templates.TemplateResponse(
            request=request,
            name="register.html",
            context={
                "request": request, "error": msg, "email": email,
                "first_name": first_name, "last_name": last_name,
                "birth_date": birth_date,
                "content_pref": content_pref, "platforms": platforms,
                "now": datetime.now().isoformat(),
                "data_max_nascita": _data_massima_nascita(),
            },
        )

    if not email:
        return err("Inserisci una email valida.")
    if not first_name.strip():
        return err("Inserisci il tuo nome.")
    if not last_name.strip():
        return err("Inserisci il tuo cognome.")

    # Validazione età 16+
    if birth_date.strip():
        from datetime import date
        try:
            bd = date.fromisoformat(birth_date.strip())
            today = date.today()
            age = today.year - bd.year - ((today.month, today.day) < (bd.month, bd.day))
            if age < 16:
                return err("Devi avere almeno 16 anni per registrarti.")
        except ValueError:
            return err("Data di nascita non valida.")

    # Password: min 8 char + almeno 1 numero o simbolo
    if len(password) < 8:
        return err("La password deve avere almeno 8 caratteri.")
    if not re.search(r"[0-9!@#$%^&*()+_=;:,.<>?@]", password):
        return err("La password deve contenere almeno un numero o un carattere speciale.")

    if password != confirm_password:
        return err("Le password non coincidono.")

    # Spunte legali obbligatorie
    if not accept_privacy:
        return err("Devi accettare la Privacy Policy per registrarti.")
    if not accept_terms:
        return err("Devi accettare i Termini di Servizio per registrarti.")
    if not accept_age:
        return err("Devi dichiarare di avere almeno 16 anni.")

    existing_user = get_user_by_email(email)
    if existing_user:
        return err("Esiste già un account con questa email.")

    user_id = create_user(
        email, password,
        first_name=first_name.strip(),
        last_name=last_name.strip(),
        birth_date=birth_date.strip(),
        # Origine catturata al primo accesso, anche giorni fa.
        signup_source=request.session.get("cg_signup_source", "") or "sito",
    )
    request.session["user_id"]    = user_id
    request.session["user_email"] = email

    # Salva preferenze onboarding
    if content_pref or platforms:
        save_user_onboarding(
            user_id, content_pref,
            platforms if isinstance(platforms, list) else [platforms]
        )

    # Prefetch daily_recommendations in BG: come per /login, evita che il
    # primo click su /profilo aspetti la generazione consigli.
    try:
        _prefetch_daily_recs_async(user_id)
    except Exception as e:
        log.debug("register: prefetch daily_recs fallita uid=%s: %s", user_id, e)

    # Flag ?registered=1 → letto da base.html per triggerare gli eventi di
    # conversione su GA4 + Meta Pixel. Il JS rimuove il flag dalla URL dopo
    # il trigger così non spara di nuovo se l'utente ricarica.
    return RedirectResponse(url="/profilo?registered=1", status_code=303)

# ── COMPLETAMENTO PROFILO (percorso Google) ───────────────────────────────
# Il modulo /register raccoglie consensi, data di nascita e preferenze nello
# stesso invio. Il login Google no: crea l'account con la sola email verificata.
# Finche' l'utente non passa di qui, l'account esiste ma e' senza consensi
# registrati — situazione che non va lasciata aperta, tanto meno da quando il
# pulsante Google sta in cima alla pagina di registrazione.
_ONBOARDING_ESENTI = (
    "/completa-profilo", "/logout", "/privacy", "/termini",
    "/static/", "/auth/", "/favicon", "/sw.js", "/manifest",
)


def _redirect_se_onboarding_pendente(request: Request):
    """
    Restituisce un RedirectResponse a /completa-profilo se l'utente in sessione
    ha l'onboarding pendente, altrimenti None.

    ⚠️ NON usare un @app.middleware("http") per questo. I middleware dichiarati
    con quel decoratore vengono aggiunti DOPO SessionMiddleware e quindi girano
    FUORI da esso: request.session solleva AssertionError. Verificato: un
    middleware dichiarato in fondo al file non vede la sessione, e con un
    try/except attorno il controllo fallirebbe in silenzio senza mai scattare.

    Le pagine esenti servono perche' privacy e termini devono restare leggibili
    PRIMA di accettarli: chiedere un consenso senza poterlo leggere non e' un
    consenso.
    """
    path = request.url.path
    if path.startswith(_ONBOARDING_ESENTI):
        return None
    user_id = request.session.get("user_id")
    if user_id and needs_onboarding(user_id):
        return RedirectResponse(url="/completa-profilo", status_code=302)
    return None


@app.get("/completa-profilo", response_class=HTMLResponse)
def completa_profilo_page(request: Request):
    user_id = request.session.get("user_id")
    if not user_id:
        return RedirectResponse(url="/login", status_code=302)
    if not needs_onboarding(user_id):
        return RedirectResponse(url="/profilo", status_code=302)

    user = get_user_by_id(user_id) or {}
    return templates.TemplateResponse(
        request=request, name="completa_profilo.html",
        context={
            "request": request,
            # Precompilati da Google: l'utente conferma invece di digitare.
            "first_name": user["first_name"] if "first_name" in user.keys() else "",
            "last_name":  user["last_name"] if "last_name" in user.keys() else "",
            "now": datetime.now().isoformat(),
            "data_max_nascita": _data_massima_nascita(),
        },
    )


@app.post("/completa-profilo", response_class=HTMLResponse)
def completa_profilo_submit(
    request: Request,
    first_name: str = Form(default=""),
    last_name: str = Form(default=""),
    birth_date: str = Form(default=""),
    accept_privacy: str = Form(default=""),
    accept_terms: str = Form(default=""),
    accept_age: str = Form(default=""),
    content_pref: str = Form(default="both"),
    platforms: list = Form(default=[]),
):
    user_id = request.session.get("user_id")
    if not user_id:
        return RedirectResponse(url="/login", status_code=302)

    def err(msg):
        return templates.TemplateResponse(
            request=request, name="completa_profilo.html",
            context={"request": request, "error": msg,
                     "first_name": first_name, "last_name": last_name,
                     "birth_date": birth_date, "content_pref": content_pref,
                     "platforms": platforms, "now": datetime.now().isoformat(),
                     "data_max_nascita": _data_massima_nascita()},
        )

    if not first_name.strip():
        return err("Inserisci il tuo nome.")
    if not last_name.strip():
        return err("Inserisci il tuo cognome.")

    # Stesse identiche regole del modulo /register: il percorso piu' rapido
    # non deve essere anche quello con meno garanzie.
    if not birth_date.strip():
        return err("Inserisci la data di nascita.")
    from datetime import date
    try:
        bd = date.fromisoformat(birth_date.strip())
        today = date.today()
        age = today.year - bd.year - ((today.month, today.day) < (bd.month, bd.day))
        if age < 16:
            return err("Devi avere almeno 16 anni per usare CosaGuardo.")
    except ValueError:
        return err("Data di nascita non valida.")

    if not accept_privacy:
        return err("Devi accettare la Privacy Policy per continuare.")
    if not accept_terms:
        return err("Devi accettare i Termini di Servizio per continuare.")
    if not accept_age:
        return err("Devi dichiarare di avere almeno 16 anni.")

    complete_onboarding(user_id, first_name, last_name, birth_date)

    if content_pref or platforms:
        try:
            save_user_onboarding(
                user_id, content_pref,
                platforms if isinstance(platforms, list) else [platforms]
            )
        except Exception as e:
            log.debug("completa-profilo: onboarding prefs fallite uid=%s: %s", user_id, e)

    try:
        _prefetch_daily_recs_async(user_id)
    except Exception as e:
        log.debug("completa-profilo: prefetch daily_recs fallita uid=%s: %s", user_id, e)

    # ?registered=1 fa scattare le conversioni GA4 + Meta Pixel. E' QUI il
    # momento giusto per il percorso Google: prima l'account esiste ma e' a
    # meta'. Senza questo, le registrazioni via Google non venivano contate
    # come conversioni da nessuna delle due piattaforme.
    return RedirectResponse(url="/profilo?registered=1", status_code=303)


@app.post("/feedback")
def save_feedback(request: Request, data: dict = Body(...)):
    user_id = request.session.get("user_id")

    if not user_id:
        return {"status": "error", "message": "not logged"}

    title = (data.get("title") or "").strip()
    content_type = (data.get("content_type") or "").strip().lower()
    feedback_type = (data.get("feedback_type") or "").strip().lower()

    if not title or not content_type or not feedback_type:
        return {"status": "error", "message": "missing data"}

    if feedback_type == "liked":
        upsert_title_state(
            user_id=user_id,
            title=title,
            content_type=content_type,
            preference="liked"
        )

    elif feedback_type == "unliked":
        # Rimuove il like (preference → vuoto). Usato dal bottone × nella
        # tab "Preferiti" di /la-mia-raccolta. NB: usiamo "" e non None
        # perché upsert_title_state usa None come sentinel "non cambiare".
        upsert_title_state(
            user_id=user_id,
            title=title,
            content_type=content_type,
            preference=""
        )

    elif feedback_type == "disliked":
        upsert_title_state(
            user_id=user_id,
            title=title,
            content_type=content_type,
            preference="disliked"
        )

    elif feedback_type == "watchlist":
        # Interruttore, come 'seen': lo stesso bottone mette e toglie.
        stato = None
        try:
            from app.db import get_title_state
            stato = get_title_state(user_id, title, content_type)
        except Exception as e:
            log.warning("save_feedback: get_title_state fallita (watchlist) uid=%s: %s", user_id, e)
        # ⚠️ Una riga scritta prima della migrazione non ha la chiave, e
        # sqlite3.Row solleva su una colonna assente invece di dare None.
        try:
            attuale = stato["watchlist"] if stato is not None else 0
        except (IndexError, KeyError, TypeError):
            attuale = 0
        upsert_title_state(
            user_id=user_id,
            title=title,
            content_type=content_type,
            watchlist=0 if attuale == 1 else 1,
        )

    elif feedback_type == "unwatchlist":
        # Toglie e basta, senza invertire: lo usa la x nella raccolta, dove un
        # interruttore rimetterebbe dentro un titolo gia' tolto altrove.
        upsert_title_state(
            user_id=user_id,
            title=title,
            content_type=content_type,
            watchlist=0,
        )

    elif feedback_type == "seen":
        current_state = None
        try:
            from app.db import get_title_state
            current_state = get_title_state(user_id, title, content_type)
        except Exception as e:
            # DB momentaneamente non raggiungibile o riga corrotta:
            # toggling parte da 0 (= "non visto"), comportamento accettabile.
            log.warning("save_feedback: get_title_state fallita per uid=%s: %s", user_id, e)
            current_state = None

        current_seen = current_state["seen"] if current_state else 0
        new_seen = 0 if current_seen == 1 else 1

        # ⚠️ "Visto" e "voglio vederlo" non possono valere insieme: segnando
        # un titolo come visto esce dalla watchlist. Il contrario NO —
        # togliere "visto" non lo rimette in lista, perche' significherebbe
        # far ricomparire fra i titoli da guardare qualcosa che l'utente ha
        # solo corretto per sbaglio.
        #
        # ⚠️ La regola sta QUI e non nel template o nell'app: la toccano il
        # sito, l'app iOS e /api/v1/raccolta. Scritta tre volte, prima o poi
        # una delle tre resta indietro.
        upsert_title_state(
            user_id=user_id,
            title=title,
            content_type=content_type,
            seen=new_seen,
            watchlist=(0 if new_seen == 1 else None),
        )

        return {"status": "ok", "seen": new_seen}

    else:
        return {"status": "error", "message": "invalid feedback type"}

    return {"status": "ok"}


@app.post("/api/recommendation-feedback")
def save_recommendation_feedback_api(request: Request, data: dict = Body(...)):
    """
    Riceve dal microform su results.html il voto (1-10) sulla QUALITÀ della
    lista di consigli prodotta dall'algoritmo, più eventuali bottoni
    quick-select e testo libero. Funziona anche per anonimi: nessun login
    richiesto, chiave = session_id stabile salvato in sessione.
    """
    try:
        rating = int(data.get("rating"))
    except (TypeError, ValueError):
        return {"status": "error", "message": "rating mancante o non valido"}
    if not (1 <= rating <= 10):
        return {"status": "error", "message": "rating fuori range (1-10)"}

    # session_id stabile per la sessione (anche anonima)
    sid = request.session.get("cg_sid")
    if not sid:
        import uuid
        sid = uuid.uuid4().hex
        request.session["cg_sid"] = sid

    user_id = request.session.get("user_id")  # None se anonimo

    # Sanitizzazione input (cap dimensioni: difesa contro payload abnormi)
    def _clean_list(v, maxn=20):
        if not isinstance(v, list):
            return []
        return [str(x)[:200] for x in v[:maxn]]

    seed        = _clean_list(data.get("seed_titles"))
    recommended = _clean_list(data.get("recommended_titles"))
    complaints  = _clean_list(data.get("complaint_buttons"), maxn=10)
    free_text   = data.get("free_text") or ""
    if not isinstance(free_text, str):
        free_text = ""
    free_text = free_text.strip()[:1000]

    try:
        from app.db import save_recommendation_feedback
        save_recommendation_feedback(
            rating=rating, session_id=sid, user_id=user_id,
            seed_titles=seed, recommended_titles=recommended,
            complaint_buttons=complaints, free_text=free_text,
        )
    except Exception as e:
        log.warning("save_recommendation_feedback_api: insert fallito: %s", e)
        return {"status": "error", "message": "errore salvataggio"}

    return {"status": "ok"}


# ─── Series tracking API ────────────────────────────────────────────────
# Permette all'utente di mantenere una lista delle serie con stato:
#   watchlist  voglio guardare
#   watching   sto guardando (con current_season)
#   completed  finito
# Usato dal widget tracking sulla detail page e dalla pagina /le-mie-serie.
_VALID_TRACKING_STATUSES = ("watchlist", "watching", "completed")


@app.post("/api/series/track")
def api_series_track(request: Request, data: dict = Body(...)):
    user_id = request.session.get("user_id")
    if not user_id:
        raise HTTPException(status_code=401, detail="login richiesto")

    try:
        tmdb_id = int(data.get("tmdb_id") or 0)
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="tmdb_id non valido")
    if tmdb_id <= 0:
        raise HTTPException(status_code=400, detail="tmdb_id non valido")

    title = (data.get("title") or "").strip()
    if not title:
        raise HTTPException(status_code=400, detail="title mancante")

    status = (data.get("status") or "").strip()
    if status not in _VALID_TRACKING_STATUSES:
        raise HTTPException(status_code=400, detail="status non valido")

    # current_season ha senso solo per 'watching'; per gli altri stati lo forziamo a None
    current_season = None
    if status == "watching":
        try:
            cs = data.get("current_season")
            current_season = int(cs) if cs is not None else None
            if current_season is not None and current_season < 0:
                current_season = None
        except (TypeError, ValueError):
            current_season = None

    # total_seasons_at_save: snapshot dal client (preso da detail.seasons).
    # Serve in Phase 2 per detection "nuova stagione disponibile".
    total_seasons = None
    try:
        ts = data.get("total_seasons")
        total_seasons = int(ts) if ts is not None else None
        if total_seasons is not None and total_seasons < 0:
            total_seasons = None
    except (TypeError, ValueError):
        total_seasons = None

    poster_url = (data.get("poster_url") or "").strip()

    try:
        set_series_tracking(
            user_id=user_id, tmdb_id=tmdb_id, title=title,
            status=status, current_season=current_season,
            total_seasons_at_save=total_seasons, poster_url=poster_url,
        )
    except ValueError as e:
        # Difesa in profondità: db rifiuta status invalidi anche se l'API li ha accettati
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        log.exception("api_series_track: set fallita uid=%s tmdb_id=%s: %s",
                      user_id, tmdb_id, e)
        raise HTTPException(status_code=500, detail="errore salvataggio")

    # Pre-popola la cache season in background: la prima visita successiva
    # alla home non avrà cache miss su questa serie. _refresh_in_background
    # è de-dup, quindi è safe chiamarlo anche su serie già in cache.
    try:
        _refresh_seasons_in_background(tmdb_id)
    except Exception as e:
        log.debug("api_series_track: bg refresh prefetch fallita: %s", e)

    return {"status": "ok", "tracking": {
        "tmdb_id": tmdb_id, "status": status,
        "current_season": current_season,
    }}


# ─── Streaming alerts (lead generation per titoli non disponibili) ──────────
# Quando l'utente atterra su una scheda di un titolo NON in streaming,
# vede il form "Avvisami quando arriva". Salviamo email + tmdb_id in
# streaming_alerts. Nessuna registrazione obbligatoria: l'email basta.
# Se l'utente è loggato, associamo anche user_id per cross-link futuro.
_EMAIL_RE = _perf_re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


@app.post("/api/streaming-alert")
def api_streaming_alert(request: Request, data: dict = Body(...)):
    # Validazione email — pattern basico, non perfetto ma blocca i mass spammer
    email = (data.get("email") or "").strip().lower()
    if not email or not _EMAIL_RE.match(email) or len(email) > 200:
        raise HTTPException(status_code=400, detail="email non valida")

    try:
        tmdb_id = int(data.get("tmdb_id") or 0)
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="tmdb_id non valido")
    if tmdb_id <= 0:
        raise HTTPException(status_code=400, detail="tmdb_id non valido")

    content_type = (data.get("content_type") or "").strip()
    if content_type not in ("movie", "tv"):
        raise HTTPException(status_code=400, detail="content_type non valido")

    title = (data.get("title") or "").strip()[:300] or None

    # user_id opzionale: se loggato, associamo per cross-link futuro
    user_id = request.session.get("user_id")

    try:
        inserted = add_streaming_alert(
            email=email,
            tmdb_id=tmdb_id,
            content_type=content_type,
            title=title,
            user_id=user_id,
        )
    except Exception as e:
        log.warning("streaming_alert: insert fallito (%s/%s/%s): %s",
                    email, tmdb_id, content_type, e)
        raise HTTPException(status_code=500, detail="errore salvataggio")

    # inserted=True → primo signup; False → email già registrata per quel titolo.
    # In entrambi i casi rispondiamo OK (UX: utente vede "✓ Ti avviseremo")
    return {"status": "ok", "already_registered": not inserted}


# ─── Web Push: chiave pubblica + sottoscrizione ────────────────────────────
@app.get("/api/push/public-key")
def api_push_public_key():
    """Il client usa questa chiave (VAPID public) come applicationServerKey."""
    return {"key": VAPID_PUBLIC_KEY, "enabled": push_is_configured()}


@app.post("/api/push/subscribe")
def api_push_subscribe(request: Request, data: dict = Body(...)):
    """Salva la sottoscrizione push del device, legata all'utente se loggato."""
    user_id = request.session.get("user_id")
    ok = save_subscription(data, user_id=user_id)
    if not ok:
        raise HTTPException(status_code=400, detail="sottoscrizione non valida")
    return {"status": "ok"}


# ─── Digital Asset Links (verifica dominio ↔ app Android TWA) ──────────────
# Servito a /.well-known/assetlinks.json: collega cosaguardo.com all'app così
# la TWA si apre a schermo intero (senza barra del browser). Deve contenere le
# impronte SHA-256 di TUTTE le chiavi che firmano l'app consegnata agli utenti.
_ASSETLINKS_FINGERPRINTS = [
    # Chiave di firma dell'app di GOOGLE (Play App Signing) — firma le release
    # consegnate agli utenti/tester. È l'impronta che rende valida la verifica TWA.
    "17:35:4B:A6:C3:4A:85:77:57:03:5C:15:67:63:85:B7:2E:36:24:62:5B:F6:4E:AE:18:BA:DD:54:6D:48:56:EE",
    # Chiave di caricamento generata da PWABuilder (utile per l'APK di test locale).
    "84:BE:C5:9C:3C:C2:0D:1A:A3:50:A2:78:74:25:C9:92:1D:C0:92:EF:26:D4:6F:A2:20:CB:B9:82:82:C8:81:85",
]


@app.get("/.well-known/assetlinks.json")
def assetlinks_json():
    return JSONResponse([{
        "relation": ["delegate_permission/common.handle_all_urls"],
        "target": {
            "namespace": "android_app",
            "package_name": "com.cosaguardo.app",
            "sha256_cert_fingerprints": _ASSETLINKS_FINGERPRINTS,
        },
    }])


# ─── Eliminazione account e dati (requisito Google Play) ───────────────────
# Pagina statica servita a /elimina-account: spiega come richiedere la
# cancellazione dell'account e quali dati vengono eliminati/conservati.
@app.get("/elimina-account", response_class=HTMLResponse)
def elimina_account_page():
    _p = os.path.join(os.path.dirname(__file__), "templates", "elimina_account.html")
    try:
        with open(_p, encoding="utf-8") as _f:
            return HTMLResponse(_f.read())
    except FileNotFoundError:
        raise HTTPException(status_code=404, detail="pagina non trovata")


# ─── Episodi di una stagione (per sezione "Episodi" del detail page) ────────
# Restituisce la lista episodi di (tmdb_id, season_number) in JSON.
# Cache lato server 7gg (series_episodes_cache). Cache HTTP 1h.
# Usato dal JS in detail.html che fa fetch async al tap della tab stagione.
@app.get("/api/series/{tmdb_id}/season/{season_number}/episodes")
def api_series_season_episodes(tmdb_id: int, season_number: int):
    if tmdb_id <= 0 or season_number < 0 or season_number > 50:
        raise HTTPException(status_code=400, detail="parametri non validi")

    # 1. Cache hit?
    cached = get_series_episodes_cache(tmdb_id, season_number, max_age_days=7)
    if cached is not None:
        return JSONResponse(
            content={
                "season":   season_number,
                "episodes": cached["episodes"],
                "cached":   True,
            },
            headers={"Cache-Control": "public, max-age=3600"}
        )

    # 2. Cache miss → fetch TMDb
    try:
        episodes = get_tv_season_episodes(tmdb_id, season_number)
    except Exception as e:
        log.warning("get_tv_season_episodes fallita per %s/%s: %s",
                    tmdb_id, season_number, e)
        episodes = []

    # 3. Salva in cache anche se vuota (evita retry continui su serie senza dati)
    try:
        upsert_series_episodes_cache(tmdb_id, season_number, episodes)
    except Exception as e:
        log.warning("upsert_series_episodes_cache fallita: %s", e)

    return JSONResponse(
        content={
            "season":   season_number,
            "episodes": episodes,
            "cached":   False,
        },
        headers={"Cache-Control": "public, max-age=3600"}
    )


@app.delete("/api/series/track/{tmdb_id}")
def api_series_untrack(request: Request, tmdb_id: int):
    user_id = request.session.get("user_id")
    if not user_id:
        raise HTTPException(status_code=401, detail="login richiesto")

    try:
        deleted = delete_series_tracking(user_id, tmdb_id)
    except Exception as e:
        log.exception("api_series_untrack: delete fallita uid=%s tmdb_id=%s: %s",
                      user_id, tmdb_id, e)
        raise HTTPException(status_code=500, detail="errore cancellazione")

    return {"status": "ok", "deleted": deleted}


# ── Titoli che TMDb non sa risolvere ───────────────────────────────────────
#
# ⚠️ Il write-back in poster_cache salva solo i titoli RISOLTI. Quelli che TMDb
# non trova non lasciano traccia, quindi a ogni apertura della raccolta o dei
# consigli personali venivano ricercati di nuovo, dal vivo, due volte a testa
# (titolo originale + titolo ripulito). Sono proprio i titoli inventati o
# storpiati dal motore dei consigli, cioe' quelli che restano li' per sempre:
# il costo non spariva mai da solo.
#
# Qui si ricorda il fallimento per qualche ora. La memoria e' del processo e
# non del database apposta: un titolo oggi introvabile puo' esistere domani
# (film appena annunciato, titolo italiano aggiunto dopo), e un dato in RAM
# che muore al prossimo deploy e' il modo piu' semplice di non incastrare
# niente in modo permanente.
_titoli_irrisolti: dict = {}
_TTL_IRRISOLTI = 6 * 3600          # secondi
_MAX_IRRISOLTI = 5000              # tetto, per non crescere all'infinito
_lock_irrisolti = _perf_threading.Lock()


def _e_irrisolto(chiave) -> bool:
    """True se questo (titolo, tipo) e' gia' fallito di recente."""
    import time as _t
    with _lock_irrisolti:
        scadenza = _titoli_irrisolti.get(chiave)
        if scadenza is None:
            return False
        if scadenza < _t.time():
            _titoli_irrisolti.pop(chiave, None)
            return False
        return True


def _segna_irrisolto(chiavi) -> None:
    import time as _t
    if not chiavi:
        return
    adesso = _t.time()
    with _lock_irrisolti:
        # Pulizia degli scaduti solo quando il dizionario cresce: farla a ogni
        # scrittura costerebbe una scansione completa per niente.
        if len(_titoli_irrisolti) > _MAX_IRRISOLTI:
            for k, v in list(_titoli_irrisolti.items()):
                if v < adesso:
                    _titoli_irrisolti.pop(k, None)
            # Se dopo la pulizia e' ancora pieno, si riparte da zero: meglio
            # qualche ricerca in piu' che un dizionario che cresce senza fine.
            if len(_titoli_irrisolti) > _MAX_IRRISOLTI:
                _titoli_irrisolti.clear()
        for k in chiavi:
            _titoli_irrisolti[k] = adesso + _TTL_IRRISOLTI


def _enrich_titles_with_posters(items):
    """Items: list di sqlite3.Row o dict che contengono almeno 'title' e
    'content_type'. Aggiunge poster_url e tmdb_id leggendo prima da poster_cache
    (veloce), poi con un fallback TMDb live per gli item non risolti — così le
    card nella raccolta hanno sempre poster E link (niente più dead-click).
    I titoli risolti live vengono ri-salvati in cache (self-healing).
    """
    if not items:
        return []
    out = [dict(r) for r in items]
    # ⚠️ Il criterio e' "manca il poster O manca il tmdb_id", e deve essere lo
    # STESSO del fallback live qui sotto. Prima la cache veniva interrogata
    # solo per chi era senza poster: una riga che aveva gia' la locandina ma
    # non l'id — ed e' il caso di daily_recommendations, che la locandina ce
    # l'ha sempre — saltava del tutto la cache e finiva dritta nel fallback
    # live. Risultato: ogni apertura di "consigli personali" e di "la mia
    # raccolta" rifaceva una ricerca TMDb per OGNI titolo, tutte le volte,
    # pur avendo la risposta gia' salvata in poster_cache.
    needs = [(d['title'], d['content_type']) for d in out
             if not d.get('poster_url') or not d.get('tmdb_id')]
    if needs:
        try:
            cache = get_poster_cache(needs)
        except Exception as e:
            log.warning("_enrich_titles_with_posters: get_poster_cache fallita: %s", e)
            cache = {}
        for d in out:
            # Si esce solo quando CI SONO ENTRAMBI. Prima bastava il poster per
            # saltare la riga, e l'id non veniva mai riempito dalla cache.
            if d.get('poster_url') and d.get('tmdb_id'):
                continue
            cached = cache.get((d['title'], d['content_type']))
            if not cached:
                continue
            if not d.get('poster_url'):
                d['poster_url'] = cached.get('poster_url', '')
            if not d.get('tmdb_id'):
                d['tmdb_id'] = cached.get('tmdb_id')

    # Fallback LIVE: item ancora senza poster O senza tmdb_id (= dead-click).
    #
    # ⚠️ Si escludono quelli gia' falliti di recente. Senza questo filtro un
    # titolo che TMDb non conosce costa due ricerche live a OGNI richiesta,
    # per sempre: il write-back qui sotto salva solo chi si risolve, quindi
    # chi fallisce non lascia traccia e ritenta all'infinito.
    still = [d for d in out
             if (not d.get('poster_url') or not d.get('tmdb_id'))
             and not _e_irrisolto((d.get('title') or '', d.get('content_type') or 'movie'))]
    if still:
        import re as _re
        from concurrent.futures import ThreadPoolExecutor, as_completed

        def _clean(t):
            # "Matrix Reloaded (The Matrix Reloaded)" -> "Matrix Reloaded"
            s = (t or '').strip()
            s = _re.sub(r'\s*\([^)]*\)\s*$', '', s).rstrip(' .\u2026')
            return s.strip()

        def _resolve(d):
            title = d.get('title') or ''
            ct = d.get('content_type') or 'movie'
            tried = []
            for cand in (title, _clean(title)):
                if not cand or cand in tried:
                    continue
                tried.append(cand)
                try:
                    if ct == 'movie':
                        info = get_movie_tmdb_info(cand)
                        if info and info.get('tmdb_id'):
                            d['tmdb_id'] = d.get('tmdb_id') or info.get('tmdb_id')
                            if not d.get('poster_url'):
                                d['poster_url'] = info.get('poster_url', '')
                            return d
                    else:
                        tv = find_tv_by_title(cand)
                        if tv and (tv.get('id') or tv.get('tv_id')):
                            d['tmdb_id'] = d.get('tmdb_id') or tv.get('id') or tv.get('tv_id')
                            if not d.get('poster_url') and tv.get('poster_path'):
                                d['poster_url'] = f"https://image.tmdb.org/t/p/w342{tv['poster_path']}"
                            return d
                except Exception as e:
                    log.debug("_enrich live resolve '%s' fallita: %s", cand, e)
            return d

        try:
            with ThreadPoolExecutor(max_workers=6) as ex:
                list(as_completed({ex.submit(_resolve, d): d for d in still}))
        except Exception as e:
            log.warning("_enrich_titles_with_posters: live fallback fallito: %s", e)

        # write-back in cache dei risolti (self-healing: la prossima volta è istantaneo)
        writeback = [{
            "title": d['title'], "content_type": d.get('content_type') or 'movie',
            "poster_url": d.get('poster_url', ''), "tmdb_id": d.get('tmdb_id'),
        } for d in still if d.get('tmdb_id') or d.get('poster_url')]
        if writeback:
            try:
                save_poster_cache(writeback)
            except Exception as e:
                log.debug("_enrich write-back cache fallito: %s", e)

        # L'altra meta' del write-back: chi NON si e' risolto. Il criterio e'
        # "manca ancora l'id", lo stesso che lo farebbe rientrare nel fallback
        # al prossimo giro.
        falliti = [(d.get('title') or '', d.get('content_type') or 'movie')
                   for d in still if not d.get('tmdb_id')]
        if falliti:
            _segna_irrisolto(falliti)
            log.debug("_enrich: %d titoli irrisolti messi in pausa per %dh",
                      len(falliti), _TTL_IRRISOLTI // 3600)

    return out


def _dedup_by_tmdb_id(items):
    """Items GIÀ ordinati per recency desc. Tiene il PRIMO (più recente)
    per ogni (content_type, tmdb_id); items senza tmdb_id passano comunque
    (non possiamo dedupare senza id univoco — sono pochi e marginali).

    Risolve il caso: due record in user_title_state con titoli leggermente
    diversi (es. "Braveheart" e "Braveheart - Cuore impavido") che mappano
    sulla stessa entità TMDb. La doppia card sparisce dall'UI; il secondo
    record in DB resta zombie ma il bottone × sulla card lo elimina al
    successivo click (re-dedup mostra il fratello rimasto).
    """
    seen_ids = set()
    out = []
    for d in items:
        tid = d.get('tmdb_id')
        ctype = d.get('content_type', '')
        if tid:
            key = (ctype, tid)
            if key in seen_ids:
                continue
            seen_ids.add(key)
        out.append(d)
    return out


@app.get("/le-mie-serie")
def le_mie_serie_redirect():
    """Vecchio URL: 301 → nuovo /la-mia-raccolta. SEO-friendly + non rompe
    eventuali bookmark/condivisioni dei primi utenti."""
    return RedirectResponse(url="/la-mia-raccolta", status_code=301)


@app.get("/la-mia-raccolta", response_class=HTMLResponse)
def la_mia_raccolta(request: Request):
    # Onboarding pendente (account Google senza consensi): niente area
    # utente finche' non passa da /completa-profilo.
    _r = _redirect_se_onboarding_pendente(request)
    if _r:
        return _r
    user_id = request.session.get("user_id")

    # Guest: render la pagina con CTA registrazione (no login redirect, più
    # persuasivo della pagina di login spogliata).
    if not user_id:
        return templates.TemplateResponse(
            request=request,
            name="la_mia_raccolta.html",
            context={
                "request":   request,
                "is_logged_in": False,
                "watching":  [],
                "watchlist": [],
                "visti":     [],
                "preferiti": [],
                "total":     0,
            },
        )

    # ── Series tracking (ha già poster_url e tmdb_id salvati al track)
    watching  = [dict(r) for r in list_series_tracking(user_id, "watching")]
    watchlist = [dict(r) for r in list_series_tracking(user_id, "watchlist")]
    completed_series = [dict(r) for r in list_series_tracking(user_id, "completed")]
    # Tag _kind per il bottone × del template (tutte e 3 le liste sono tracking)
    for lst in (watching, watchlist, completed_series):
        for s in lst:
            s['_kind'] = 'series-tracked'

    # ── Film visti (binario, dal vecchio user_title_state)
    seen_films = []
    try:
        seen_raw = get_seen_titles_full(user_id, content_type="movie")
        seen_films = _enrich_titles_with_posters(seen_raw)
        for f in seen_films:
            f['_kind'] = 'film-seen'
    except Exception as e:
        log.warning("la-mia-raccolta: get_seen_titles_full fallita uid=%s: %s", user_id, e)

    # ── Film in watchlist (stessa logica dei visti: titolo + poster risolto)
    #
    # ⚠️ Stesso schema della scheda "Visti", che gia' unisce due sorgenti:
    # le serie hanno il loro tracking con la stagione, i film stanno su
    # user_title_state. Qui si uniscono per la scheda "Voglio guardare".
    watchlist_film = []
    try:
        wl_raw = get_watchlist_titles_full(user_id, content_type="movie")
        watchlist_film = _enrich_titles_with_posters(wl_raw)
        for f in watchlist_film:
            f['_kind'] = 'film-watchlist'
    except Exception as e:
        log.warning("la-mia-raccolta: get_watchlist_titles_full fallita uid=%s: %s", user_id, e)

    watchlist = watchlist + watchlist_film
    watchlist.sort(key=lambda x: x.get('updated_at') or '', reverse=True)
    watchlist = _dedup_by_tmdb_id(watchlist)

    # ── Tab "Visti" = serie completate + film visti, ordinato per recency, dedup
    visti = completed_series + seen_films
    visti.sort(key=lambda x: x.get('updated_at') or '', reverse=True)
    visti = _dedup_by_tmdb_id(visti)

    # ── Preferiti (film + serie con preference='liked')
    preferiti = []
    try:
        liked_raw = get_liked_states_by_user(user_id)
        preferiti = _enrich_titles_with_posters(liked_raw)
        for p in preferiti:
            p['_kind'] = 'liked'
        # Già ordinati per updated_at desc da get_liked_states_by_user
        preferiti = _dedup_by_tmdb_id(preferiti)
    except Exception as e:
        log.warning("la-mia-raccolta: get_liked_states_by_user fallita uid=%s: %s", user_id, e)

    total = len(watching) + len(watchlist) + len(visti) + len(preferiti)

    return templates.TemplateResponse(
        request=request,
        name="la_mia_raccolta.html",
        context={
            "request":   request,
            "is_logged_in": True,
            "watching":  watching,
            "watchlist": watchlist,
            "visti":     visti,
            "preferiti": preferiti,
            "total":     total,
        },
    )
# ────────────────────────────────────────────────────────────────────────


@app.post("/logout")
def logout(request: Request):
    request.session.clear()
    return RedirectResponse(url="/", status_code=303)

@app.post("/login")
def login_submit(
    request: Request,
    email: str = Form(...),
    password: str = Form(...)
):
    email = email.strip().lower()
    user = verify_user(email, password)

    if not user:
        return templates.TemplateResponse(
            request=request,
            name="login.html",
            context={
                "request": request,
                "error": "Email o password non corrette."
            },
        )

    request.session["user_id"] = user["id"]
    request.session["user_email"] = user["email"]

    # Prefetch daily_recommendations in BG: il primo click su /profilo dopo
    # il login non aspetterà più la generazione (~1 minuto altrimenti).
    try:
        _prefetch_daily_recs_async(user["id"])
    except Exception as e:
        log.debug("login: prefetch daily_recs fallita uid=%s: %s", user["id"], e)

    return RedirectResponse(url="/profilo?logged_in=1", status_code=303)

@app.post("/recommend")
def recommend_submit(
    request: Request,
    content_type: str = Form("movie"),
    movie1: str = Form(""),
    movie2: str = Form(""),
    movie3: str = Form(""),
    movie4: str = Form(""),
    movie5: str = Form(""),
    movie6: str = Form(""),
):
    # POST -> Redirect -> GET (PRG): evita l'avviso "Conferma reinvio modulo"
    # al refresh (fastidioso dentro l'app). Reindirizza ai risultati come GET,
    # coi titoli nella query string. Bonus: la pagina risultati diventa
    # condivisibile/bookmarkabile.
    from urllib.parse import urlencode
    _params = [("content_type", content_type)]
    for _i, _m in enumerate([movie1, movie2, movie3, movie4, movie5, movie6], 1):
        if _m and _m.strip():
            _params.append((f"movie{_i}", _m.strip()))
    return RedirectResponse(url="/recommend?" + urlencode(_params), status_code=303)


@app.get("/recommend")
def recommend(
    request: Request,
    content_type: str = Query("movie"),
    movie1: str = Query(""),
    movie2: str = Query(""),
    movie3: str = Query(""),
    movie4: str = Query(""),
    movie5: str = Query(""),
    movie6: str = Query(""),
):
    seed_titles = [
        m.strip()
        for m in [movie1, movie2, movie3, movie4, movie5, movie6]
        if m.strip()
    ]

    # ── Cache check ────────────────────────────────────────────────────────
    import hashlib as _hl
    # Versione algoritmo nella chiave: ogni cambio del motore consigli la fa
    # cambiare → le voci vecchie diventano irraggiungibili (niente liste stale).
    # Bump questa stringa a ogni revisione dell'algoritmo (es. "v3", "v4"...).
    _ALGO_VERSION = "movie-tmdb-v7"
    _cache_key = _hl.md5(
        ("|".join(sorted(t.lower() for t in seed_titles)) + content_type + _ALGO_VERSION).encode()
    ).hexdigest()
    _cached = get_search_cache(_cache_key)
    if _cached:
        # Hit cache — risposta istantanea
        user_id = request.session.get("user_id")
        if user_id and seed_titles:
            create_search(user_id=user_id, seed_titles=", ".join(seed_titles), content_type=content_type)
        # Aggiorna is_seen/is_liked in base allo stato utente corrente
        if user_id:
            title_states = get_title_states_map(user_id, content_type)
            for rec in _cached.get("recommendations", []):
                state_key = rec.get("title","").strip().lower()
                rec_state = title_states.get(state_key, {})
                rec["is_seen"]     = rec_state.get("seen", 0) == 1
                rec["is_liked"]    = rec_state.get("preference") == "liked"
                rec["is_disliked"] = rec_state.get("preference") == "disliked"
        return templates.TemplateResponse(
            request=request, name="results.html",
            context={**_cached, "request": request},
        )
    # ──────────────────────────────────────────────────────────────────────

    user_id = request.session.get("user_id")
    if user_id and seed_titles:
        create_search(
            user_id=user_id,
            seed_titles=", ".join(seed_titles),
            content_type=content_type,
        )

    if content_type == "movie":
        result = recommend_from_seed_titles(seed_titles, top_k=10, per_seed_limit=30)
    elif content_type == "tv":
        result = recommend_tv_from_seed_titles(seed_titles)
    else:
        result = {
            "resolved_seeds": [],
            "missing_titles": seed_titles,
            "recommendations": [],
        }

    resolved_seeds = result["resolved_seeds"]
    missing_titles = result["missing_titles"]
    recommendations = result["recommendations"]

    user_id = request.session.get("user_id")
    excluded_titles = []
    title_states = {}

    if user_id:
        seen_titles = get_seen_titles_by_user(user_id, content_type)
        disliked_titles = get_disliked_titles_by_user(user_id, content_type)
        excluded_titles = list(set(seen_titles + disliked_titles))
        title_states = get_title_states_map(user_id, content_type)

    if excluded_titles:
        recommendations = [
            rec for rec in recommendations
            if rec.get("title", "").strip().lower() not in excluded_titles
        ]

    pretty_resolved_seeds = []
    for seed in resolved_seeds:
        pretty_resolved_seeds.append({
            **seed,
            "title": prettify_title(seed["title"]),
        })

    enriched_recommendations = []
    if content_type == "movie":
        # Fetch TMDb in parallelo per tutti i risultati
        from concurrent.futures import ThreadPoolExecutor, as_completed
        def _fetch_tmdb(rec):
            return rec, get_movie_tmdb_info(rec["title"])
        tmdb_results = {}
        with ThreadPoolExecutor(max_workers=8) as ex:
            futures = {ex.submit(_fetch_tmdb, rec): rec for rec in recommendations}
            for fut in as_completed(futures):
                try:
                    rec, tmdb_info = fut.result()
                    tmdb_results[rec["title"]] = tmdb_info
                except Exception as e:
                    # 1 titolo TMDb non risolto su 12+ è normale; il rec
                    # resta con poster vuoto. DEBUG perché frequente.
                    log.debug("recommend: _fetch_tmdb fallita: %s", e)

    for rec in recommendations:
        if content_type == "movie":
            tmdb_info = tmdb_results.get(rec["title"]) or {}
        else:
            tmdb_info = {
                "display_title": rec["title"],
                "poster_url": (
                    f"https://image.tmdb.org/t/p/w500{rec.get('poster_path')}"
                    if rec.get("poster_path")
                    else ""
                ),
                "overview": rec.get("overview", ""),
            }

        state_key = rec.get("title", "").strip().lower()
        rec_state = title_states.get(state_key, {})
        is_seen = rec_state.get("seen", 0) == 1
        preference = rec_state.get("preference")

        why_titles = [prettify_title(t) for t in rec.get("why_titles", [])]

        if len(why_titles) == 1:
            why_text = f"Ti potrebbe piacere perché richiama {why_titles[0]}."
        elif len(why_titles) == 2:
            why_text = (
                f"Ti potrebbe piacere perché ha affinità con "
                f"{why_titles[0]} e {why_titles[1]}."
            )
        elif len(why_titles) >= 3:
            why_text = (
                f"Ti potrebbe piacere perché combina elementi vicini a "
                f"{why_titles[0]}, {why_titles[1]} e {why_titles[2]}."
            )
        else:
            why_text = "Ti potrebbe piacere per affinità con i titoli che hai inserito."

        if content_type == "movie":
            enriched_recommendations.append({
                "title": tmdb_info["display_title"] or prettify_title(rec["title"]),
                "poster_url": tmdb_info["poster_url"] or "",
                "overview": tmdb_info["overview"] or "",
                "appearances": rec.get("appearances", 1),
                "avg_score": round(rec.get("avg_score", rec.get("score", 0)), 3),
                "why_recommended": why_text,
                "explanation": rec.get("explanation", ""),
                "badge": rec.get("badge", ""),
                "ui_signals": rec.get("ui_signals", []),
                "match_score": rec.get("match_score", 0),
                "genre_score_ui": rec.get("genre_score_ui", 0),
                "vibe_score_ui": rec.get("vibe_score_ui", 0),
                "genre_score": round(rec.get("components", {}).get("genre_score", 0), 3),
                "tag_score": round(rec.get("components", {}).get("tag_score", 0), 3),
                "collab_score": round(rec.get("components", {}).get("collab_score", 0), 3),
                "keyword_score": 0,
                "matched_keywords": [],
                "tmdb_id": tmdb_info.get("tmdb_id") if tmdb_info else None,
                "is_seen": is_seen,
                "is_liked": preference == "liked",
                "is_disliked": preference == "disliked",
            })
        else:
            enriched_recommendations.append({
                "title": tmdb_info["display_title"] or prettify_title(rec["title"]),
                "poster_url": tmdb_info["poster_url"] or "",
                "overview": tmdb_info["overview"] or "",
                "appearances": rec.get("appearances", 1),
                "avg_score": round(rec.get("avg_score", rec.get("score", 0)), 3),
                "why_recommended": why_text,
                "explanation": rec.get("explanation", ""),
                "badge": rec.get("badge", ""),
                "ui_signals": rec.get("ui_signals", []),
                "match_score": rec.get("match_score", 0),
                "genre_score_ui": rec.get("genre_score_ui", 0),
                "vibe_score_ui": rec.get("vibe_score_ui", 0),
                "genre_score": 0,
                "tag_score": round(rec.get("keyword_score", 0), 3),
                "collab_score": 0,
                "keyword_score": round(rec.get("keyword_score", 0), 3),
                "matched_keywords": rec.get("matched_keywords", []),
                "tmdb_id": rec.get("tv_id"),
            })

    # ── Fallback garantito: minimo 3 risultati ───────────────────────────
    MIN_RESULTS = 3
    if len(enriched_recommendations) < MIN_RESULTS:
        needed = MIN_RESULTS - len(enriched_recommendations)
        existing_titles = {r["title"].lower() for r in enriched_recommendations}

        # Franchise keys già usati — per evitare sequel/prequel dello stesso seed
        used_franchise_keys = set()
        for r in enriched_recommendations:
            fk = get_franchise_key(r["title"])
            if fk: used_franchise_keys.add(fk)
        # Aggiungi anche i seed come franchise esclusi
        for seed in seed_titles:
            fk = get_franchise_key(seed)
            if fk: used_franchise_keys.add(fk)

        def _is_franchise_dup(title):
            """
            True se il titolo è franchise-dup rispetto a:
            - candidati già accettati (evita sequel tra i fallback)
            - seed originali
            """
            fk = get_franchise_key(title)
            # 1. Franchise key già visto tra i candidati accettati
            if fk and fk in used_franchise_keys:
                return True
            # 2. Overlap diretto con i seed
            for seed in seed_titles:
                if is_same_franchise(seed, title):
                    return True
            # 3. Overlap diretto con titoli già accettati nel fallback
            for accepted in existing_titles:
                if is_same_franchise(accepted, title):
                    return True
            return False

        fallback_recs = []

        # Livello 1: film simili al primo seed riconosciuto via TMDb
        first_resolved = resolved_seeds[0] if resolved_seeds else None
        if first_resolved and content_type == "movie":
            first_tmdb = get_movie_tmdb_info(first_resolved.get("title",""))
            if first_tmdb and first_tmdb.get("tmdb_id"):
                similars = get_similar_movies_tmdb(first_tmdb["tmdb_id"], limit=needed + 3)
                for s in similars:
                    t = s["title"]
                    if t.lower() in existing_titles: continue
                    if _is_franchise_dup(t): continue
                    existing_titles.add(t.lower())
                    fk = get_franchise_key(t)
                    if fk: used_franchise_keys.add(fk)
                    fallback_recs.append(s)
                    if len(fallback_recs) >= needed: break

        # Livello 2: per TV — usa get_similar_tv sul primo seed
        if content_type == "tv" and len(fallback_recs) < needed:
            from core.recommendation_tv import find_tv_by_title, get_similar_tv
            if seed_titles:
                tv = find_tv_by_title(seed_titles[0])
                if tv and tv.get("tv_id"):
                    similars = get_similar_tv(tv["tv_id"], limit=needed + 3)
                    for s in similars:
                        t = s.get("title","")
                        if not t or t.lower() in existing_titles: continue
                        if _is_franchise_dup(t): continue
                        existing_titles.add(t.lower())
                        fk = get_franchise_key(t)
                        if fk: used_franchise_keys.add(fk)
                        pp = s.get("poster_path","")
                        poster = f"https://image.tmdb.org/t/p/w342{pp}" if pp else s.get("poster_url","")
                        fallback_recs.append({
                            "title":       t,
                            "poster_url":  poster,
                            "tmdb_id":     s.get("tv_id"),
                            "overview":    (s.get("overview","") or "")[:200],
                            "is_fallback": True,
                        })
                        if len(fallback_recs) >= needed: break

        # Livello 3 (garantito): popolari del genere del primo seed — sempre funziona
        if len(fallback_recs) < needed:
            # Prova a ricavare il genere dal primo seed riconosciuto
            genre_id = 18  # dramma come default
            if resolved_seeds and content_type == "movie":
                try:
                    from core.recommendation_api import get_movie_genres
                    genres = get_movie_genres(resolved_seeds[0].get("title",""))
                    if genres:
                        # Mappa nome genere → ID TMDb
                        g_map = {"azione":28,"commedia":35,"thriller":53,"horror":27,
                                 "dramma":18,"fantascienza":878,"animazione":16,"crimine":80}
                        for g in genres:
                            gid = g_map.get(g.lower())
                            if gid: genre_id = gid; break
                except Exception as e:
                    # Genere non risolvibile: cadiamo sul default (dramma).
                    log.debug("fallback recs: get_movie_genres fallita: %s", e)
            elif content_type == "tv":
                genre_id = 18  # dramma TV

            pops = get_popular_by_genre_tmdb(genre_id, content_type, limit=needed + 5)
            for p in pops:
                t = p["title"]
                if t.lower() in existing_titles: continue
                if _is_franchise_dup(t): continue
                existing_titles.add(t.lower())
                fk = get_franchise_key(t)
                if fk: used_franchise_keys.add(fk)
                fallback_recs.append(p)
                if len(fallback_recs) >= needed: break

        # Aggiungi i fallback con badge dedicato
        for fb in fallback_recs[:needed]:
            enriched_recommendations.append({
                "title":           fb.get("title",""),
                "poster_url":      fb.get("poster_url",""),
                "overview":        fb.get("overview",""),
                "tmdb_id":         fb.get("tmdb_id"),
                "appearances":     1,
                "avg_score":       0,
                "why_recommended": "",
                "explanation":     "Potrebbe piacerti in base al tuo stile.",
                "badge":           "💡 Potrebbe piacerti",
                "ui_signals":      [],
                "match_score":     0,
                "genre_score_ui":  0,
                "vibe_score_ui":   0,
                "genre_score":     0,
                "tag_score":       0,
                "collab_score":    0,
                "keyword_score":   0,
                "matched_keywords": [],
                "is_seen":         False,
                "is_liked":        False,
                "is_disliked":     False,
            })
    # ──────────────────────────────────────────────────────────────────────

    # Salva in cache per ricerche future identiche
    _cache_data = {
        "resolved_seeds":  pretty_resolved_seeds,
        "missing_titles":  missing_titles,
        "recommendations": enriched_recommendations,
        "content_type":    content_type,
    }
    if enriched_recommendations:
        save_search_cache(_cache_key, _cache_data)

    return templates.TemplateResponse(
        request=request,
        name="results.html",
        context={
            "resolved_seeds": pretty_resolved_seeds,
            "missing_titles": missing_titles,
            "recommendations": enriched_recommendations,
            "content_type": content_type,
        },
    )


@app.get("/search-fast", response_class=JSONResponse)
def search_fast(q: str = "", content_type: str = "movie"):
    """
    Autocomplete veloce:
    - Film: solo DB locale (<10ms)
    - TV: TMDb con cache server-side (prima call ~200ms, successive <1ms)
    Il client ha anche una cache propria in app.js.
    """
    query = q.strip()
    if len(query) < 2:
        return []
    if content_type == "tv":
        return search_tv_series(query, limit=8)
    return search_movies_fast(query, limit=8)


@app.get("/search", response_class=JSONResponse)
def search(q: str = "", content_type: str = "movie"):
    query = q.strip()

    print("SEARCH DEBUG -> q:", query, "| content_type:", content_type)

    if len(query) < 2:
        return []

    if content_type == "movie":
        results = search_movies(query, limit=8)
    elif content_type == "tv":
        results = search_tv_series(query, limit=8)
    else:
        results = []

    return results


@app.get("/watch-providers", response_class=JSONResponse)
def watch_providers(title: str = "", content_type: str = "movie"):
    if not title.strip():
        return {}
    return get_watch_providers(title.strip(), content_type=content_type)


# ── Cache sezione "simili" delle schede /film e /serie ─────────────────────
# È il pezzo costoso di queste pagine: a ogni vista lanciava il motore consigli
# + fetch poster (~4-5s, e i bot mascherati da utente lo facevano partire). I
# titoli simili sono uguali per tutti e cambiano di rado → li calcoliamo una
# volta e li teniamo in cache per tmdb_id. Dalla 2ª vista: zero motore, zero
# chiamate TMDb. Lo stato utente (preferiti/visto/tracking) resta SEMPRE
# calcolato al volo nella rotta, fuori da questa cache.

def _cached_similar_movies(tmdb_id: int, title: str) -> list:
    from core.tmdb_cache import cached_call

    def _build():
        out = []
        try:
            res = recommend_from_seed_titles([title], top_k=6, per_seed_limit=20)
            recs = res.get("recommendations", [])[:6]
            if recs:
                from concurrent.futures import ThreadPoolExecutor, as_completed

                def _fetch_one(rec):
                    return rec, get_movie_tmdb_info(rec["title"])

                tmdb_by_title = {}
                with ThreadPoolExecutor(max_workers=6) as ex:
                    futures = [ex.submit(_fetch_one, r) for r in recs]
                    for fut in as_completed(futures):
                        try:
                            rec, info = fut.result(timeout=4)
                            tmdb_by_title[rec["title"]] = info
                        except Exception as e:
                            log.debug("similar movie tmdb fetch fail: %s", e)
                for rec in recs:
                    info = tmdb_by_title.get(rec["title"])
                    if info and info.get("poster_url"):
                        sid = info.get("tmdb_id")
                        out.append({
                            "title":        info.get("display_title") or rec["title"],
                            "poster_url":   info["poster_url"],
                            "tmdb_id":      sid,
                            "content_type": "movie",
                            "seo_slug":     get_slug_by_tmdb_id(sid, "movie") if sid else None,
                        })
        except Exception as e:
            log.warning("_cached_similar_movies build fail '%s': %s", title, e)
        return out

    return cached_call(f"detail:similar:movie:{tmdb_id}", _build)


# Generi TV che non hanno senso come "serie simile" in una guida streaming
# italiana: telenovelas e daily soap (migliaia di episodi senza dati), TG,
# talk show e reality locali. Stessi ID usati da is_low_value_feed_item()
# in core/recommendation_api.py.
_SIMILAR_TV_BAD_GENRES = {10763, 10766, 10767, 10764}


def _is_junk_similar_tv(rec: dict) -> bool:
    """
    True se la serie non merita di comparire tra i suggeriti.

    Nasce dalle telenovelas filippine (Tanging Yaman, Sa Puso Ko lingatan Ka)
    che uscivano senza poster e, una volta aperte, mostravano un elenco
    infinito di episodi vuoti.

    I controlli su overview e vote_count si applicano SOLO se il campo e'
    presente: recommend_tv_from_seed_titles non garantisce lo schema, e un
    controllo cieco scarterebbe tutto.
    """
    if not isinstance(rec, dict):
        return True

    # 1. Senza poster non e' presentabile (ed e' il sintomo che si vedeva).
    if not (rec.get("poster_path") or "").strip():
        return True

    # 2. Generi esclusi, se il campo c'e'
    for g in (rec.get("genre_ids") or []):
        if g in _SIMILAR_TV_BAD_GENRES:
            return True

    # 3. Trama italiana vuota = titolo mai localizzato per il mercato IT
    if "overview" in rec and not (rec.get("overview") or "").strip():
        return True

    # 4. Praticamente sconosciuto
    if "vote_count" in rec:
        try:
            if int(rec.get("vote_count") or 0) < 20:
                return True
        except (TypeError, ValueError):
            return True

    return False


def _cached_similar_tv(tmdb_id: int, title: str) -> list:
    from core.tmdb_cache import cached_call

    def _build():
        out = []
        try:
            res = recommend_tv_from_seed_titles([title])
            # Si scorre l'intera lista fermandosi ai primi 6 titoli validi:
            # prima si prendevano i primi 6 e basta, quindi bastavano due
            # scarti per ritrovarsi con quattro card.
            for rec in res.get("recommendations", []):
                if len(out) >= 6:
                    break
                if _is_junk_similar_tv(rec):
                    continue
                pp = rec.get("poster_path", "")
                sid = rec.get("tv_id")
                out.append({
                    "title":        rec.get("title", ""),
                    "poster_url":   f"https://image.tmdb.org/t/p/w342{pp}",
                    "tmdb_id":      sid,
                    "content_type": "tv",
                    "seo_slug":     get_slug_by_tmdb_id(sid, "tv") if sid else None,
                })
        except Exception as e:
            log.warning("_cached_similar_tv build fail '%s': %s", title, e)
        return out

    return cached_call(f"detail:similar:tv:{tmdb_id}", _build)


# ═══════════════════════════════════════════════════════════════════════════
# Media temporanei per la pubblicazione social
#
# ⚠️ PERCHE' ESISTONO. Instagram non accetta il file: accetta un INDIRIZZO da
# cui scaricarselo. Si crea il contenitore passando l'url del video, Meta se lo
# va a prendere dai suoi server, e solo quando e' pronto si pubblica. Quindi il
# video montato sul PC deve stare qualche minuto a un indirizzo pubblico.
#
# ⚠️ PERCHE' NON SOTTO /api/v1/. Quelle rotte sono dietro il guard geografico,
# e i server di Meta che scaricano il video non sono in Italia: il download
# fallirebbe e si vedrebbe solo un contenitore che non diventa mai pronto,
# senza un errore che punti alla causa. Questo prefisso sta fuori dal guard
# apposta — e deve restarci.
#
# Le difese sono altre, e sono tre: un segreto condiviso per caricare, un nome
# di file casuale che non si indovina, e la cancellazione automatica. Il file
# resta pubblico il minimo necessario e la cartella non diventa un archivio
# aperto.
# ═══════════════════════════════════════════════════════════════════════════

from fastapi import UploadFile, File, Header
import json          # ⚠️ main.py non lo importava a livello di modulo: lo usava
                     # solo dentro una funzione, con un altro nome. Il codice
                     # della coda lo dava per disponibile e falliva con
                     # "name 'json' is not defined" al primo accodamento.
import tempfile as _tempfile
import secrets as _secrets
import re as _re_media
from pathlib import Path as _Path_media

# ⚠️ ACCANTO AL DATABASE, NON IN /tmp. Il disco di Render e' effimero: un
# deploy o un riavvio svuota /tmp. Un contenuto montato oggi e programmato per
# domani si ritroverebbe senza file proprio nel momento della pubblicazione, e
# il motivo sarebbe invisibile. Il database invece vive su un disco che
# sopravvive ai riavvii — deve, altrimenti a ogni deploy spariscono gli utenti
# — quindi mettendo i media nella SUA cartella ereditano la stessa durata
# senza che questo codice debba sapere dove quel disco e' montato.
_MEDIA_TEMP_DIR = _Path_media(
    os.path.dirname(os.environ.get("DATABASE_PATH", "")) or _tempfile.gettempdir()
) / "media_social"
_MEDIA_TEMP_TOKEN = os.environ.get("MEDIA_TEMP_TOKEN", "")
_MEDIA_TEMP_ORE = 6
_MEDIA_TEMP_MAX_MB = 150
_MEDIA_TEMP_ESTENSIONI = {".mp4", ".mov", ".jpg", ".jpeg", ".png"}
_MEDIA_TEMP_NOME_OK = _re_media.compile(r"^[A-Za-z0-9_-]{8,64}\.[A-Za-z0-9]{2,4}$")


def _media_temp_autorizza(token: str) -> None:
    """
    ⚠️ Se la variabile d'ambiente non e' impostata NON si apre a tutti: si
    chiude a tutti. Un endpoint che carica file e che diventa libero perche'
    qualcuno ha dimenticato una variabile e' il modo classico di regalare uno
    spazio di hosting a chi passa.
    """
    if not _MEDIA_TEMP_TOKEN:
        raise HTTPException(status_code=503, detail="media temporanei non configurati")
    if not token or not _secrets.compare_digest(token, _MEDIA_TEMP_TOKEN):
        raise HTTPException(status_code=403, detail="non autorizzato")


def _media_temp_pulisci() -> None:
    """
    Toglie i file scaduti.

    ⚠️ RISPARMIA QUELLI CITATI DALLA CODA. Senza questo controllo lo spazzino
    cancellerebbe il video di un post programmato per domani — e domani la
    pubblicazione fallirebbe senza che niente faccia pensare allo spazzino.
    """
    import time as _t
    try:
        from app.db import media_ancora_in_uso
        protetti = media_ancora_in_uso()
    except Exception as e:
        # Se non si riesce a sapere cosa e' in uso NON si cancella niente:
        # perdere un video programmato costa piu' di qualche MB di troppo.
        log.warning("media_temp: pulizia saltata, coda non leggibile: %s", e)
        return

    limite = _t.time() - _MEDIA_TEMP_ORE * 3600
    try:
        for f in _MEDIA_TEMP_DIR.iterdir():
            try:
                if f.name in protetti:
                    continue
                if f.is_file() and f.stat().st_mtime < limite:
                    f.unlink()
            except Exception:
                pass
    except FileNotFoundError:
        pass


def _media_temp_percorso(nome: str) -> "_Path_media":
    """
    ⚠️ Il nome si valida con una lista di caratteri AMMESSI, non togliendo
    quelli vietati. Un nome come "..%2f..%2fetc%2fpasswd" supera qualunque
    filtro per sottrazione; qui non supera il primo controllo.
    """
    if not _MEDIA_TEMP_NOME_OK.match(nome or ""):
        raise HTTPException(status_code=404, detail="non trovato")
    p = (_MEDIA_TEMP_DIR / nome).resolve()
    if p.parent != _MEDIA_TEMP_DIR.resolve():
        raise HTTPException(status_code=404, detail="non trovato")
    return p


@app.post("/media-temp", response_class=JSONResponse)
async def media_temp_carica(file: UploadFile = File(...),
                            x_media_token: str = Header(None)):
    """Riceve un file e restituisce l'indirizzo pubblico da dare a Meta."""
    _media_temp_autorizza(x_media_token)

    estensione = os.path.splitext(file.filename or "")[1].lower()
    if estensione not in _MEDIA_TEMP_ESTENSIONI:
        raise HTTPException(status_code=400,
                            detail=f"estensione non ammessa: {estensione}")

    _MEDIA_TEMP_DIR.mkdir(parents=True, exist_ok=True)
    _media_temp_pulisci()

    nome = _secrets.token_urlsafe(24).replace("-", "_") + estensione
    destinazione = _MEDIA_TEMP_DIR / nome

    # ⚠️ Si legge a pezzi e si controlla la dimensione STRADA FACENDO. Fidarsi
    # dell'header content-length significa accettare che chi carica dica la
    # verita'; leggere tutto in memoria significa che un file enorme fa cadere
    # il processo invece di ricevere un errore.
    massimo = _MEDIA_TEMP_MAX_MB * 1024 * 1024
    scritti = 0
    try:
        with open(destinazione, "wb") as out:
            while True:
                pezzo = await file.read(1024 * 1024)
                if not pezzo:
                    break
                scritti += len(pezzo)
                if scritti > massimo:
                    out.close()
                    destinazione.unlink(missing_ok=True)
                    raise HTTPException(status_code=413,
                                        detail=f"oltre {_MEDIA_TEMP_MAX_MB} MB")
                out.write(pezzo)
    except HTTPException:
        raise
    except Exception as e:
        destinazione.unlink(missing_ok=True)
        log.exception("media_temp_carica fallito: %s", e)
        raise HTTPException(status_code=500, detail="salvataggio non riuscito")

    log.info("media_temp: caricato %s (%d KB)", nome, scritti // 1024)
    return {"nome": nome,
            "url": f"https://cosaguardo.com/media-temp/{nome}",
            "byte": scritti}


@app.get("/media-temp/{nome}")
def media_temp_servi(nome: str):
    """
    Serve il file. Senza segreto: deve poterlo scaricare Meta, che non ha modo
    di mandarci un'intestazione nostra. La difesa qui e' il nome casuale.
    """
    from fastapi.responses import FileResponse as _FileResponse
    p = _media_temp_percorso(nome)
    if not p.is_file():
        raise HTTPException(status_code=404, detail="non trovato")
    return _FileResponse(str(p))


@app.delete("/media-temp/{nome}", response_class=JSONResponse)
def media_temp_cancella(nome: str, x_media_token: str = Header(None)):
    """Cancella subito dopo la pubblicazione, senza aspettare la scadenza."""
    _media_temp_autorizza(x_media_token)
    p = _media_temp_percorso(nome)
    esisteva = p.is_file()
    p.unlink(missing_ok=True)
    return {"cancellato": esisteva}


# ═══════════════════════════════════════════════════════════════════════════
# Coda di pubblicazione social
#
# ⚠️ PERCHE' LA PUBBLICAZIONE STA QUI E NON SUL PC. Instagram non sa
# programmare un post: l'API pubblica nell'istante in cui la chiami. Se
# l'orologio stesse sul PC e il PC fosse spento alle 18, non uscirebbe niente.
# E tenendo la logica di pubblicazione solo qui, il percorso "pubblica subito"
# e quello programmato sono LO STESSO CODICE: il PC si limita a caricare il
# file e ad accodare. Due implementazioni della stessa cosa divergono sempre,
# e divergono proprio nel ramo che si prova meno.
# ═══════════════════════════════════════════════════════════════════════════

_SOCIAL_PAGINA_ID = os.environ.get("SOCIAL_PAGINA_ID", "")
_SOCIAL_PAGINA_TOKEN = os.environ.get("SOCIAL_PAGINA_TOKEN", "")
_SOCIAL_IG_ID = os.environ.get("SOCIAL_IG_ID", "")
_SOCIAL_API = os.environ.get("SOCIAL_API_VERSIONE", "v26.0")
_SOCIAL_ATTESA_MAX = 420
_SOCIAL_TENTATIVI_MAX = 3


def _social_graph(metodo: str, percorso: str, parametri: dict):
    """Una chiamata all'API Graph. Restituisce (dati, errore)."""
    import urllib.request as _ur, urllib.parse as _up, urllib.error as _ue
    url = f"https://graph.facebook.com/{_SOCIAL_API}{percorso}"
    if metodo == "GET":
        req = _ur.Request(url + "?" + _up.urlencode(parametri))
    else:
        req = _ur.Request(url, data=_up.urlencode(parametri).encode("utf-8"),
                          method=metodo)
    try:
        with _ur.urlopen(req, timeout=180) as r:
            return json.loads(r.read().decode("utf-8")), None
    except _ue.HTTPError as e:
        try:
            corpo = json.loads(e.read().decode("utf-8"))
        except Exception:
            corpo = {"error": {"message": f"HTTP {e.code}"}}
        return None, corpo.get("error", corpo)
    except Exception as e:
        return None, {"message": f"{type(e).__name__}: {e}"}


def _social_attendi(creation_id: str) -> None:
    """
    Aspetta che Meta abbia scaricato ed elaborato il video.

    ⚠️ Pubblicare un contenitore non ancora pronto restituisce un errore
    generico che sembra un problema di permessi: si finisce a rigenerare
    token che stavano benissimo.
    """
    import time as _t
    inizio = _t.time()
    while _t.time() - inizio < _SOCIAL_ATTESA_MAX:
        dati, err = _social_graph("GET", f"/{creation_id}", {
            "fields": "status_code,status", "access_token": _SOCIAL_PAGINA_TOKEN})
        if err:
            raise RuntimeError(f"stato non leggibile: {err.get('message')}")
        stato = dati.get("status_code")
        if stato == "FINISHED":
            return
        if stato == "ERROR":
            raise RuntimeError(
                f"Meta non ha elaborato il video ({dati.get('status')}). "
                f"Causa tipica: non e' riuscita a SCARICARLO.")
        _t.sleep(5)
    raise RuntimeError(f"contenitore non pronto entro {_SOCIAL_ATTESA_MAX}s")


@app.get("/social/stato", response_class=JSONResponse)
def social_stato(chiave: str = Query("")):
    """
    A chi appartiene davvero il token di Meta configurato.

    ⚠️ ESISTE PER UN ERRORE COSTATO UNA PUBBLICAZIONE. Il 15/10 il token e'
    stato rigenerato e su Render e' finito il token UTENTE al posto di quello
    di PAGINA: due campi vicini nello stesso file, indistinguibili a occhio
    (iniziano entrambi per "EAA"). Tutto sembrava a posto, e il problema si e'
    manifestato quattro giorni dopo, alle 19:30, come
    "Any of the pages_read_engagement... must be granted before impersonating
    a user's page" — un messaggio che sembra parlare di permessi mancanti
    mentre il permesso c'era: era sbagliato il token.

    ⚠️ Il trucco per distinguerli senza l'app secret: /me con un token di
    PAGINA restituisce la PAGINA, con un token utente restituisce la PERSONA.
    Basta confrontare l'id con SOCIAL_PAGINA_ID.
    """
    if not _MEDIA_TEMP_TOKEN or not _secrets.compare_digest(chiave or "", _MEDIA_TEMP_TOKEN):
        raise HTTPException(status_code=403, detail="non autorizzato")

    fuori = {
        "pagina_id_atteso": _SOCIAL_PAGINA_ID or "(non configurato)",
        "instagram_id_atteso": _SOCIAL_IG_ID or "(non configurato)",
        "token_configurato": bool(_SOCIAL_PAGINA_TOKEN),
        "versione_api": _SOCIAL_API,
    }
    if not _SOCIAL_PAGINA_TOKEN:
        fuori["esito"] = "manca SOCIAL_PAGINA_TOKEN"
        return fuori

    dati, err = _social_graph("GET", "/me", {
        "fields": "id,name", "access_token": _SOCIAL_PAGINA_TOKEN})
    if err:
        fuori["esito"] = "token non valido"
        fuori["motivo"] = err.get("message")
        return fuori

    fuori["il_token_appartiene_a"] = {"id": dati.get("id"), "nome": dati.get("name")}

    if dati.get("id") == _SOCIAL_PAGINA_ID:
        fuori["tipo_token"] = "pagina"
        fuori["esito"] = "ok"
    else:
        # Qui sta il valore di questo endpoint: dire QUALE errore e' stato
        # fatto, non solo che qualcosa non va.
        fuori["tipo_token"] = "NON di questa pagina"
        fuori["esito"] = "SBAGLIATO"
        fuori["motivo"] = (
            f"Il token appartiene a '{dati.get('name')}' (id {dati.get('id')}), "
            f"non alla pagina {_SOCIAL_PAGINA_ID}. Se il nome e' una PERSONA, su "
            f"Render e' finito il token utente invece di quello di pagina: in "
            f"_segreti_meta.json serve 'pagina_token' dentro 'pagine', non "
            f"'token_utente_60gg'.")

    # L'account Instagram e' raggiungibile con questo token?
    if _SOCIAL_IG_ID:
        d2, e2 = _social_graph("GET", f"/{_SOCIAL_IG_ID}", {
            "fields": "id,username", "access_token": _SOCIAL_PAGINA_TOKEN})
        if e2:
            fuori["instagram"] = {"ok": False, "motivo": e2.get("message")}
        else:
            fuori["instagram"] = {"ok": True, "username": d2.get("username")}
            if fuori.get("esito") == "ok":
                fuori["esito"] = "ok — pagina e Instagram raggiungibili"

    return fuori


def _social_commenta(oggetto_id: str, testo: str):
    """
    Pubblica il commento sotto a un contenuto gia' uscito. (ok, motivo).

    ⚠️ PUBBLICA, NON FISSA. Fissare un commento in cima non esiste in nessuna
    delle API — ne' Instagram ne' Facebook ne' YouTube: e' una funzione solo
    da app. Quindi quel gesto resta a mano. Il valore di automatizzare la
    pubblicazione e' un altro: il commento col link al sito c'e' comunque,
    anche nei giorni in cui l'app non la apri, ed essendo immediato e' il
    primo della lista, che e' poi il motivo per cui lo fissavi.

    ⚠️ Niente YouTube, deliberatamente. Li' commentare richiede
    youtube.force-ssl, che da' accesso completo in scrittura al canale
    (cancellare video compreso), mentre oggi l'automazione ha solo
    youtube.upload. Allargare quel permesso per un commento al giorno
    significa che un token rubato puo' fare danni veri invece che caricare un
    video di troppo. Su YouTube il commento si mette a mano.
    """
    dati, err = _social_graph("POST", f"/{oggetto_id}/comments", {
        "message": testo, "access_token": _SOCIAL_PAGINA_TOKEN})
    if err:
        return False, (err.get("message") or "errore non specificato")[:200]
    return True, dati.get("id", "")


def _social_pubblica(formato: str, piattaforme: str, didascalia: str,
                     nomi_media: list, extra: dict = None) -> dict:
    """Pubblica e restituisce gli id ottenuti. Solleva in caso di errore."""
    extra = extra or {}
    url = [f"https://cosaguardo.com/media-temp/{n}" for n in nomi_media]
    for n in nomi_media:
        if not (_MEDIA_TEMP_DIR / n).is_file():
            raise RuntimeError(f"il file {n} non c'e' piu'")

    # ⚠️ Instagram puo' avere un set di immagini SUO.
    #
    # I caroselli di Instagram non accettano il 9:16: il rapporto piu' alto
    # ammesso e' 4:5. Dandogli le slide 1080x1920 pensate per TikTok, la
    # decisione su cosa farne restava sua — a volte le ritagliava (post a
    # tutta larghezza), a volte le rimpiccioliva (bande scure ai lati, il
    # post al 70% della larghezza). Due caroselli della stessa serie
    # uscivano diversi.
    #
    # Ora carosello.py genera anche un set 1080x1350 e pubblica.py lo manda
    # qui dentro `extra`. Se manca — contenuti accodati prima di questo
    # cambio — si usano le slide normali come sempre.
    nomi_ig = [n for n in (extra.get("media_instagram") or []) if n]
    if nomi_ig and all((_MEDIA_TEMP_DIR / n).is_file() for n in nomi_ig):
        url_ig = [f"https://cosaguardo.com/media-temp/{n}" for n in nomi_ig]
    else:
        if nomi_ig:
            log.warning("coda_social: slide Instagram dedicate indicate ma non "
                        "piu' sul disco, uso quelle normali")
        url_ig = url

    esiti = {}
    e_video = nomi_media and nomi_media[0].lower().endswith((".mp4", ".mov"))

    if "instagram" in piattaforme and _SOCIAL_IG_ID:
        if e_video:
            dati, err = _social_graph("POST", f"/{_SOCIAL_IG_ID}/media", {
                "media_type": "REELS", "video_url": url[0],
                "caption": didascalia, "access_token": _SOCIAL_PAGINA_TOKEN})
            if err:
                raise RuntimeError(f"Instagram, creazione: {err.get('message')}")
            contenitore = dati["id"]
        else:
            figli = []
            # url_ig e non url: le slide 4:5 quando ci sono. Vedi in cima
            # alla funzione.
            for u in url_ig:
                dati, err = _social_graph("POST", f"/{_SOCIAL_IG_ID}/media", {
                    "image_url": u, "is_carousel_item": "true",
                    "access_token": _SOCIAL_PAGINA_TOKEN})
                if err:
                    raise RuntimeError(f"Instagram, immagine: {err.get('message')}")
                figli.append(dati["id"])
            dati, err = _social_graph("POST", f"/{_SOCIAL_IG_ID}/media", {
                "media_type": "CAROUSEL", "children": ",".join(figli),
                "caption": didascalia, "access_token": _SOCIAL_PAGINA_TOKEN})
            if err:
                raise RuntimeError(f"Instagram, carosello: {err.get('message')}")
            contenitore = dati["id"]

        _social_attendi(contenitore)
        dati, err = _social_graph("POST", f"/{_SOCIAL_IG_ID}/media_publish", {
            "creation_id": contenitore, "access_token": _SOCIAL_PAGINA_TOKEN})
        if err:
            raise RuntimeError(f"Instagram, pubblicazione: {err.get('message')}")
        esiti["instagram"] = dati.get("id")
        # ⚠️ In un try suo e non fatale: il post e' GIA' USCITO. Se il
        # commento fallisse dentro il blocco principale, la riga tornerebbe
        # in coda e Instagram pubblicherebbe un doppione. Un commento da
        # mettere a mano costa molto meno.
        if extra.get("commento") and esiti["instagram"]:
            ok, motivo = _social_commenta(esiti["instagram"], extra["commento"])
            esiti["instagram_commento" if ok else "instagram_commento_errore"] = motivo

    if "facebook" in piattaforme and _SOCIAL_PAGINA_ID and e_video:
        # ⚠️ Facebook NON fa fallire tutto. Se Instagram e' uscito e Facebook
        # no, rimettere la riga in coda farebbe ripubblicare su Instagram al
        # tentativo dopo. Tre follower non valgono un doppione.
        dati, err = _social_graph("POST", f"/{_SOCIAL_PAGINA_ID}/videos", {
            "file_url": url[0], "description": didascalia,
            "access_token": _SOCIAL_PAGINA_TOKEN})
        if err:
            log.warning("coda_social: Facebook fallito: %s", err.get("message"))
            esiti["facebook_errore"] = err.get("message")
        else:
            esiti["facebook"] = dati.get("id")
            if extra.get("commento") and esiti["facebook"]:
                ok, motivo = _social_commenta(esiti["facebook"], extra["commento"])
                esiti["facebook_commento" if ok else "facebook_commento_errore"] = motivo

    if "youtube" in piattaforme and e_video:
        # ⚠️ Non fatale, per lo stesso motivo di Facebook: se Instagram e'
        # gia' uscito, far fallire tutta la riga la rimetterebbe in coda e
        # Instagram riceverebbe un doppione. Un caricamento YouTube da
        # rifare a mano costa molto meno.
        try:
            # ⚠️ Il titolo di YouTube e' un campo a parte, non la didascalia:
            # i testi che il generatore scrive hanno una riga "TITOLO YouTube"
            # proprio perche' la' serve un titolo breve e qui invece va tutto
            # il testo. Se mancasse, si ripiega sulla prima riga della
            # didascalia — brutto ma pubblicabile, meglio di un errore.
            titolo = (extra.get("titolo_youtube") or "").strip()
            if not titolo:
                titolo = (didascalia or "").strip().splitlines()[0] if didascalia else ""
                log.warning("coda_social: nessun titolo YouTube, uso la prima "
                            "riga della didascalia")
            esiti["youtube"] = _youtube_carica(nomi_media[0], titolo, didascalia)
        except Exception as e:
            log.warning("coda_social: YouTube fallito: %s", e)
            esiti["youtube_errore"] = str(e)[:300]

    if "tiktok" in piattaforme:
        # ⚠️ Come Facebook, non fa fallire tutto: se Instagram e' gia' uscito,
        # rimettere la riga in coda la ripubblicherebbe la', e un doppione su
        # Instagram costa molto piu' di una bozza TikTok da rifare a mano.
        try:
            if e_video:
                pid = _tiktok_carica_bozza(url[0])
                # ⚠️ Non basta avere il publish_id: quello dice solo che TikTok
                # ha accettato la richiesta, non che il contenuto sia arrivato.
                # Vedi _tiktok_attendi_esito.
                _tiktok_attendi_esito(pid)
                esiti["tiktok_bozza"] = pid
            else:
                # Il carosello di foto passa da un endpoint diverso, che a
                # differenza di quello video porta con se' anche il testo.
                pid = _tiktok_carica_foto(
                    url, extra.get("titolo_tiktok", ""), didascalia)
                _tiktok_attendi_esito(pid)
                esiti["tiktok_foto"] = pid
        except Exception as e:
            log.warning("coda_social: TikTok fallito: %s", e)
            esiti["tiktok_errore"] = str(e)[:200]

    # ⚠️ NON BASTA CHE "esiti" NON SIA VUOTO. Facebook e TikTok sono stati resi
    # non fatali per non far ripubblicare Instagram al tentativo successivo —
    # giusto quando Instagram e' uscito davvero. Ma se la riga ha SOLO quelle
    # piattaforme, o se nessuna e' riuscita, quel ragionamento non vale piu':
    # il risultato conterrebbe solo chiavi "_errore" e la riga finirebbe
    # marcata "pubblicato" pur non avendo pubblicato niente. E' esattamente
    # cio' che e' successo alla prima prova TikTok: errore salvato, riga verde.
    # ⚠️ "_commento" escluso: un commento riuscito non e' una pubblicazione
    # riuscita. Senza questo filtro, una riga in cui l'unica cosa andata bene
    # fosse un commento risulterebbe pubblicata.
    riusciti = [k for k in esiti
                if not k.endswith("_errore") and "_commento" not in k]
    if not riusciti:
        motivi = "; ".join(f"{k}: {v}" for k, v in esiti.items()) or "nessun esito"
        raise RuntimeError(f"nessuna piattaforma ha pubblicato — {motivi}")
    return esiti


def _coda_social_giro() -> None:
    """Un giro della coda: prende al massimo una riga scaduta e la lavora."""
    from datetime import datetime as _dt, timezone as _tz
    from app.db import prendi_post_da_pubblicare, chiudi_post

    adesso = _dt.now(_tz.utc).replace(tzinfo=None).isoformat(timespec="seconds")
    riga = prendi_post_da_pubblicare(adesso, _SOCIAL_TENTATIVI_MAX)
    if not riga:
        return

    log.info("coda_social: lavoro la riga %s (%s)", riga["id"], riga["formato"])
    try:
        nomi = json.loads(riga["media"])
        # ⚠️ .get e non [""]: la colonna extra e' stata aggiunta dopo, e una
        # riga accodata prima di quel deploy non la ha affatto.
        try:
            extra = json.loads(riga.get("extra") or "{}")
        except Exception:
            extra = {}
        esiti = _social_pubblica(riga["formato"], riga["piattaforme"],
                                 riga["didascalia"], nomi, extra)
        chiudi_post(riga["id"], "pubblicato", risultato=json.dumps(esiti))
        log.info("coda_social: riga %s pubblicata: %s", riga["id"], esiti)
        # ⚠️ Dopo chiudi_post e in un try suo. Il contenuto e' gia' uscito: se
        # la notifica fallisse dentro il blocco principale, l'except qui sotto
        # rimetterebbe la riga in coda e la ripubblicherebbe. Un messaggio
        # perso e' un fastidio, un doppione no.
        try:
            _notifica_pubblicazione(riga, esiti)
        except Exception as e:
            log.warning("coda_social: notifica non inviata per la riga %s: %s",
                        riga["id"], e)
        # I media servivano solo a questo: il giro di pulizia li togliera'
        # ora che la riga non li protegge piu'.
    except Exception as e:
        log.warning("coda_social: riga %s fallita: %s", riga["id"], e)
        chiudi_post(riga["id"], "errore", errore=str(e))


@app.on_event("startup")
def _avvia_coda_social():
    """
    Il worker della coda. Un giro al minuto.

    ⚠️ Non parte se mancano le credenziali: un thread che gira a vuoto ogni
    minuto riempie i log di errori identici e nasconde quelli veri.
    """
    if not (_SOCIAL_PAGINA_TOKEN and (_SOCIAL_IG_ID or _SOCIAL_PAGINA_ID)):
        log.info("coda_social: worker non avviato (credenziali social assenti)")
        return
    if os.environ.get("DISABLE_CODA_SOCIAL"):
        log.info("coda_social: worker disattivato da variabile d'ambiente")
        return

    import threading as _th
    import time as _t

    def _lavora():
        while True:
            try:
                _coda_social_giro()
            except Exception as e:
                log.exception("coda_social: giro fallito: %s", e)
            _t.sleep(60)

    _th.Thread(target=_lavora, daemon=True, name="coda_social").start()
    log.info("coda_social: worker avviato (un giro al minuto)")


@app.post("/coda-social", response_class=JSONResponse)
def coda_social_accoda(
    pubblicare_il: str = Body(..., embed=True),
    formato: str = Body("duo", embed=True),
    piattaforme: str = Body("instagram,facebook", embed=True),
    didascalia: str = Body(..., embed=True),
    media: list = Body(..., embed=True),
    extra: dict = Body(None, embed=True),
    da_approvare: bool = Body(False, embed=True),
    x_media_token: str = Header(None),
):
    """Mette un contenuto in coda. I media devono essere gia' stati caricati."""
    _media_temp_autorizza(x_media_token)

    if not media:
        raise HTTPException(status_code=400, detail="nessun media")
    for n in media:
        if not (_MEDIA_TEMP_DIR / _media_temp_percorso(n).name).is_file():
            raise HTTPException(status_code=400, detail=f"media non trovato: {n}")

    # ⚠️ L'import e la scrittura stanno dentro il try, e il motivo vero
    # dell'errore torna al chiamante invece di diventare un "Internal Server
    # Error" muto. Questo endpoint lo chiama solo chi ha il segreto, quindi
    # non si sta raccontando niente a sconosciuti — e senza il motivo si
    # finisce a indovinare fra codice non aggiornato, tabella mancante e
    # permessi sul disco, che richiedono rimedi del tutto diversi.
    try:
        from app.db import accoda_post, init_coda_social
    except ImportError as e:
        log.error("coda_social: db.py non aggiornato: %s", e)
        raise HTTPException(
            status_code=500,
            detail=f"db.py sul server non ha le funzioni della coda ({e}). "
                   f"Va aggiornato anche quello, non solo main.py.")

    try:
        stato = "da_approvare" if da_approvare else "in_attesa"
        pid = accoda_post(pubblicare_il, formato, piattaforme, didascalia,
                          json.dumps(list(media)),
                          json.dumps(extra) if extra else "", stato)
    except Exception as e:
        # Tabella assente: la si crea e si riprova una volta. Capita quando il
        # processo gira da prima del deploy che ha introdotto la tabella.
        if "no such table" in str(e).lower():
            log.warning("coda_social: tabella assente, la creo ora")
            try:
                init_coda_social()
                pid = accoda_post(pubblicare_il, formato, piattaforme,
                                  didascalia, json.dumps(list(media)),
                                  json.dumps(extra) if extra else "",
                                  "da_approvare" if da_approvare else "in_attesa")
            except Exception as e2:
                log.exception("coda_social: creazione tabella fallita: %s", e2)
                raise HTTPException(status_code=500, detail=f"coda non scrivibile: {e2}")
        else:
            log.exception("coda_social: accodamento fallito: %s", e)
            raise HTTPException(status_code=500, detail=f"accodamento fallito: {e}")

    log.info("coda_social: accodato %s per %s (%s)", pid, pubblicare_il, stato)
    return {"id": pid, "pubblicare_il": pubblicare_il, "stato": stato}


@app.get("/coda-social", response_class=JSONResponse)
def coda_social_elenco(x_media_token: str = Header(None)):
    _media_temp_autorizza(x_media_token)
    from app.db import lista_coda
    return {"coda": lista_coda()}


@app.get("/coda-social/{post_id}/testo", response_class=HTMLResponse)
def coda_social_testo(post_id: int, chiave: str = Query("")):
    """
    La didascalia di una riga, da aprire dal telefono.

    ⚠️ Esiste per un limite della bozza TikTok: l'endpoint della casella
    accetta solo il video, il campo per il testo c'e' solo nella pubblicazione
    diretta. Quindi la didascalia va scritta a mano in app — e averla sul
    telefono con un pulsante per copiarla evita di doverla rincorrere sul PC
    mentre si e' sull'altro dispositivo.
    """
    if not _MEDIA_TEMP_TOKEN or not _secrets.compare_digest(chiave or "", _MEDIA_TEMP_TOKEN):
        return _tiktok_pagina("Pagina non disponibile",
                              "<p>Questo indirizzo non è pubblico.</p>", 403)
    from app.db import get_connection
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT didascalia FROM coda_social WHERE id = ?", (post_id,))
        r = cur.fetchone()
    finally:
        conn.close()
    if not r:
        return _tiktok_pagina("Non trovato",
                              f"<p>Nessuna riga con id {post_id}.</p>", 404)

    import html as _html
    testo = _html.escape(r["didascalia"])
    return _tiktok_pagina("Didascalia", f"""
<p style="text-align:left;white-space:pre-wrap;background:#ffffff10;
   padding:1rem;border-radius:.6rem;color:#eef1f8" id="t">{testo}</p>
<button class="b" onclick="navigator.clipboard.writeText(
   document.getElementById('t').innerText).then(()=>{{
   this.textContent='Copiata'}})"
   style="border:0;font-size:1rem;cursor:pointer;background:#6ea8fe;
   color:#0a0f21;font-weight:700;padding:.9rem 1.8rem;border-radius:.6rem">
   Copia la didascalia</button>""")


@app.get("/coda-social/{post_id}/tiktok", response_class=JSONResponse)
def coda_social_stato_tiktok(post_id: int, x_media_token: str = Header(None)):
    """Com'e' andata davvero la bozza su TikTok."""
    _media_temp_autorizza(x_media_token)
    from app.db import get_connection
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT risultato FROM coda_social WHERE id = ?", (post_id,))
        r = cur.fetchone()
    finally:
        conn.close()
    if not r or not r["risultato"]:
        raise HTTPException(status_code=404, detail="riga senza risultato")
    try:
        salvato = json.loads(r["risultato"])
    except Exception:
        salvato = {}
    pid = salvato.get("tiktok_bozza")
    if not pid:
        # ⚠️ Se non c'e' un publish_id ma c'e' un errore salvato, quello e' il
        # dato che serve: rispondere solo "non trovato" nasconderebbe proprio
        # il motivo per cui non c'e'.
        return {"publish_id": None,
                "errore_salvato": salvato.get("tiktok_errore"),
                "risultato": salvato}
    return {"publish_id": pid, "tiktok": _tiktok_stato(pid)}


@app.post("/coda-social/{post_id}/riprova", response_class=JSONResponse)
def coda_social_riprova(post_id: int, quando: str = Body("", embed=True),
                        x_media_token: str = Header(None)):
    """
    Azzera i tentativi di una riga esaurita, con un orario nuovo.

    ⚠️ Serve perche' dopo tre fallimenti il worker non riprova piu' (ed e'
    giusto: senza quel limite una riga rotta ciclerebbe per sempre). Ma quando
    la causa era esterna e l'hai sistemata — un token sbagliato, per dire — i
    media sono ancora li' e rifare tutto il giro dal PC sarebbe assurdo.

    ⚠️ L'orario e' OBBLIGATORIO: una riga esaurita ha per forza una data
    passata, e rimetterla in coda cosi' com'e' la farebbe uscire all'istante.
    Il pericolo e' proprio che funzioni.
    """
    _media_temp_autorizza(x_media_token)
    if not quando:
        raise HTTPException(status_code=400,
                            detail="serve 'quando' (ISO UTC): senza, la riga "
                                   "uscirebbe subito")
    from app.db import riprova_post
    if not riprova_post(post_id, quando):
        raise HTTPException(status_code=404,
                            detail=f"la riga {post_id} non esiste, oppure e' "
                                   f"gia' stata pubblicata o annullata")
    log.info("coda_social: riga %s rimessa in coda per %s", post_id, quando)
    return {"id": post_id, "pubblicare_il": quando, "stato": "in_attesa"}


@app.delete("/coda-social/{post_id}", response_class=JSONResponse)
def coda_social_annulla(post_id: int, x_media_token: str = Header(None)):
    """
    Toglie dalla coda un post non ancora uscito.

    ⚠️ Non cancella la riga, la marca 'annullato'. Serve a sapere domani che
    quel contenuto era stato programmato e poi tolto: una riga sparita non
    distingue "annullato da me" da "non e' mai stato accodato", e la seconda
    e' un sintomo, non una scelta.
    """
    _media_temp_autorizza(x_media_token)
    from app.db import annulla_post
    fatto = annulla_post(post_id)
    if not fatto:
        raise HTTPException(
            status_code=409,
            detail="riga non annullabile: o non esiste, o e' gia' uscita, "
                   "oppure il worker la sta pubblicando proprio ora")
    log.info("coda_social: annullato il post %s", post_id)
    return {"annullato": post_id}


# ═══════════════════════════════════════════════════════════════════════════
# Notifiche a Marco
#
# ⚠️ TUTTO PASSA DA _notifica(). Oggi sotto c'e' Telegram; se un domani si
# passa a WhatsApp o all'email, si cambia una funzione e nient'altro. Chi
# chiama non sa e non deve sapere quale canale sta usando — e' il motivo per
# cui questo blocco esiste invece di chiamare Telegram direttamente dal worker.
#
# ⚠️ Una notifica che fallisce NON deve far fallire la pubblicazione. Il post
# e' gia' uscito: tornare indietro non si puo', e marcare la riga in errore la
# farebbe ripubblicare. Qui si registra e si tira dritto.
# ═══════════════════════════════════════════════════════════════════════════

_TG_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
_TG_CHAT = os.environ.get("TELEGRAM_CHAT_ID", "")


def _tg_scappa(t: str) -> str:
    """Telegram in modalita' HTML accetta pochi tag: il resto va protetto."""
    return (t or "").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _notifica_dettaglio(testo_html: str):
    """
    Manda un messaggio e restituisce (riuscito, motivo).

    ⚠️ Il motivo serve. Un semplice False non distingue "manca una variabile"
    da "token sbagliato" da "non hai mai scritto al bot" — tre cause che si
    risolvono in tre modi diversi, e indovinare fra loro costa piu' tempo che
    riportare la risposta di Telegram cosi' com'e'.
    """
    import urllib.request as _ur, urllib.parse as _up, urllib.error as _ue

    mancanti = [n for n, v in (("TELEGRAM_BOT_TOKEN", _TG_TOKEN),
                               ("TELEGRAM_CHAT_ID", _TG_CHAT)) if not v]
    if mancanti:
        return False, f"variabili mancanti sul server: {', '.join(mancanti)}"

    dati = _up.urlencode({
        "chat_id": _TG_CHAT, "text": testo_html, "parse_mode": "HTML",
        "disable_web_page_preview": "true",
    }).encode("utf-8")
    try:
        req = _ur.Request(f"https://api.telegram.org/bot{_TG_TOKEN}/sendMessage",
                          data=dati, method="POST")
        with _ur.urlopen(req, timeout=30) as r:
            risposta = json.loads(r.read().decode("utf-8"))
        if risposta.get("ok"):
            return True, "inviato"
        return False, str(risposta.get("description") or risposta)[:300]
    except _ue.HTTPError as e:
        # ⚠️ Il corpo dell'errore di Telegram contiene la descrizione vera —
        # "Unauthorized" per un token sbagliato, "chat not found" se non hai
        # mai scritto al bot o l'id e' errato. Il solo numero non basta.
        try:
            corpo = json.loads(e.read().decode("utf-8"))
            motivo = corpo.get("description") or f"HTTP {e.code}"
        except Exception:
            motivo = f"HTTP {e.code}"
        if e.code == 401:
            motivo += " — il token non è valido (l'hai rigenerato su BotFather?)"
        if "chat not found" in str(motivo).lower():
            motivo += " — scrivi un messaggio al bot, o l'id è sbagliato"
        return False, str(motivo)[:300]
    except Exception as e:
        return False, f"{type(e).__name__}: {e}"


def _notifica(testo_html: str) -> bool:
    """
    Manda un messaggio. Restituisce True se e' partito.

    Il testo usa i pochi tag HTML che Telegram accetta: <b>, <i>, <a>, <code>,
    <pre>. Un blocco <pre> su Telegram si copia con un tocco — ed e' il motivo
    per cui la didascalia di TikTok viene mandata cosi'.
    """
    ok, motivo = _notifica_dettaglio(testo_html)
    if not ok:
        log.warning("notifica non inviata: %s", motivo)
    return ok


@app.get("/telegram/chat-id", response_class=JSONResponse)
def telegram_chat_id(chiave: str = Query("")):
    """
    Trova il tuo chat_id dopo che hai scritto al bot.

    ⚠️ Esiste per non farti costruire a mano un indirizzo che contiene il
    token: un url del genere finisce nella cronologia del browser, e il token
    di un bot e' una credenziale a tutti gli effetti.
    """
    if not _MEDIA_TEMP_TOKEN or not _secrets.compare_digest(chiave or "", _MEDIA_TEMP_TOKEN):
        raise HTTPException(status_code=403, detail="non autorizzato")
    if not _TG_TOKEN:
        raise HTTPException(status_code=503, detail="manca TELEGRAM_BOT_TOKEN")
    import urllib.request as _ur
    with _ur.urlopen(f"https://api.telegram.org/bot{_TG_TOKEN}/getUpdates",
                     timeout=30) as r:
        dati = json.loads(r.read().decode("utf-8"))
    chat = []
    for u in dati.get("result", []):
        m = u.get("message") or u.get("channel_post") or {}
        c = m.get("chat") or {}
        if c.get("id") and c["id"] not in [x["id"] for x in chat]:
            chat.append({"id": c["id"],
                         "nome": c.get("first_name") or c.get("title") or "",
                         "username": c.get("username", "")})
    if not chat:
        return {"chat": [], "nota": "Manda un messaggio qualsiasi al bot e "
                                    "ricarica questa pagina."}
    return {"chat": chat, "nota": "Metti l'id in TELEGRAM_CHAT_ID su Render."}


@app.get("/telegram/prova", response_class=JSONResponse)
def telegram_prova(chiave: str = Query("")):
    """Manda un messaggio di prova, per verificare che la catena funzioni."""
    if not _MEDIA_TEMP_TOKEN or not _secrets.compare_digest(chiave or "", _MEDIA_TEMP_TOKEN):
        raise HTTPException(status_code=403, detail="non autorizzato")
    ok, motivo = _notifica_dettaglio("<b>CosaGuardo</b>\nLe notifiche funzionano.")
    return {"inviato": ok, "motivo": motivo,
            "token_configurato": bool(_TG_TOKEN),
            "chat_id_configurato": bool(_TG_CHAT)}


def _notifica_pubblicazione(riga: dict, esiti: dict) -> None:
    """
    I messaggi che arrivano quando un contenuto e' uscito.

    ⚠️ PIU' MESSAGGI, NON UNO SOLO. I testi da incollare — la didascalia di
    TikTok e il commento da fissare — vanno ognuno in un messaggio SUO, senza
    nemmeno un'etichetta dentro. Stando tutti in un blocco unico insieme al
    riepilogo, copiare il messaggio portava via anche "Uscito su: Instagram,
    Facebook..." e bisognava ripulire a mano ogni volta, col telefono, davanti
    al post da pubblicare. Un messaggio = una cosa da copiare.
    """
    nomi = {"instagram": "Instagram", "facebook": "Facebook",
            "youtube": "YouTube", "tiktok_bozza": "TikTok (bozza)",
            "tiktok_foto": "TikTok (carosello in casella)"}

    # ⚠️ "_commento" va escluso da questo elenco: senza il filtro, una chiave
    # come "instagram_commento" finirebbe fra le piattaforme uscite e il
    # messaggio direbbe "Uscito su: Instagram, instagram_commento".
    def e_piattaforma(k):
        return not k.endswith("_errore") and "_commento" not in k

    usciti = [nomi.get(k, k) for k in esiti if e_piattaforma(k)]
    falliti = [f"{nomi.get(k[:-7], k[:-7])}: {v}"
               for k, v in esiti.items()
               if k.endswith("_errore") and "_commento" not in k]

    righe = [f"<b>{_tg_scappa(riga.get('formato','contenuto'))} pubblicato</b>",
             "Uscito su: " + (", ".join(usciti) or "—")]
    if falliti:
        righe.append("\n⚠️ Non riuscito su:\n" + "\n".join(_tg_scappa(f) for f in falliti))

    try:
        commento = json.loads(riga.get("extra") or "{}").get("commento", "")
    except Exception:
        commento = ""

    # ── didascalia TikTok ──
    #
    # ⚠️ La regola non e' "video si', carosello no", ed era quella prima.
    # Il ragionamento di partenza era corretto: l'endpoint dei caroselli porta
    # con se' titolo e descrizione, quello dei video no, quindi il testo
    # serviva solo per i reel. Ma vale a patto che il carosello ARRIVI: se
    # TikTok lo scarta, ci si ritrova senza il contenuto e senza il testo per
    # rimediare a mano — il peggiore dei due casi.
    #
    # Quindi: si manda quando a TikTok serve incollarlo (bozza video) OPPURE
    # quando a TikTok non e' arrivato niente e tocca pubblicare a mano.
    _tiktok_fallito = bool(esiti.get("tiktok_errore"))
    _serve_didascalia = bool(esiti.get("tiktok_bozza")) or _tiktok_fallito
    didascalia = riga.get("didascalia", "") if _serve_didascalia else ""

    # ── commento: dove e' andato da solo e dove no ──
    da_incollare = ""
    if commento:
        fatti = [nomi[k.replace("_commento", "")] for k in esiti
                 if k.endswith("_commento") and k.replace("_commento", "") in nomi]
        da_fare = [nomi.get(k, k) for k in esiti if e_piattaforma(k)
                   and f"{k}_commento" not in esiti]
        non_riusciti = [f"{nomi.get(k.replace('_commento_errore',''), k)}: {v}"
                        for k, v in esiti.items() if k.endswith("_commento_errore")]

        if fatti:
            righe.append(f"\n💬 Commento pubblicato su: {', '.join(fatti)}")
        if non_riusciti:
            righe.append("\n⚠️ Commento non riuscito su:\n"
                         + "\n".join(_tg_scappa(n) for n in non_riusciti))
        if da_fare or non_riusciti:
            dove = ", ".join(da_fare) or "le piattaforme qui sopra"
            righe.append(f"\nCommento da mettere a mano su {_tg_scappa(dove)}.")
            da_incollare = commento
        if fatti:
            # ⚠️ Si dice ogni volta perche' e' il passaggio che resta a mano e
            # che non ha nessun promemoria: fissare in cima non esiste in
            # nessuna API, e senza questa riga passerebbe di mente.
            righe.append("\n<i>Fissarlo in cima resta da fare in app: "
                         "nessuna API lo permette.</i>")
    elif usciti:
        # ⚠️ Detto esplicitamente invece di tacere: senza questa riga, un
        # contenuto accodato prima che il commento esistesse non ne parla
        # affatto, e sembra che il commento automatico sia rotto.
        righe.append("\n<i>Nessun commento salvato per questo contenuto.</i>")

    # Cosa arriva dopo, cosi' i messaggi nudi qui sotto si capiscono.
    code = []
    if didascalia:
        code.append("la didascalia per TikTok")
    if da_incollare:
        code.append("il commento")
    if code:
        # Senza aggettivi: "didascalia" e' femminile e "commento" maschile,
        # e una concordanza sbagliata su un messaggio che arrivi ogni giorno
        # si nota.
        coda = " e poi ".join(code)
        ognuno = "ognuno in un messaggio a parte" if len(code) > 1 else "in un messaggio a parte"
        righe.append(f"\n↓ Qui sotto {coda}, {ognuno} da copiare.")

    _notifica("\n".join(righe))

    # ⚠️ Messaggi SENZA etichetta, solo il testo: copiando il messaggio intero
    # si ottiene esattamente quello che serve e niente altro. E' il punto di
    # tutta questa separazione.
    if didascalia:
        _notifica(f"<pre>{_tg_scappa(didascalia)}</pre>")
    if da_incollare:
        _notifica(f"<pre>{_tg_scappa(da_incollare)}</pre>")


# ═══════════════════════════════════════════════════════════════════════════
# TikTok — collegamento dell'account e caricamento in bozza
#
# ⚠️ PERCHE' LA BOZZA E NON LA PUBBLICAZIONE DIRETTA. Il "direct post" richiede
# un audit piu' severo, e soprattutto non serve: su TikTok l'audio nativo si
# sceglie solo dentro l'app. Il video arriva nella casella, Marco apre, mette
# l'audio e pubblica. Trenta secondi, e in cambio nessun audit.
# ═══════════════════════════════════════════════════════════════════════════

_TIKTOK_KEY = os.environ.get("TIKTOK_CLIENT_KEY", "")
_TIKTOK_SECRET = os.environ.get("TIKTOK_CLIENT_SECRET", "")
_TIKTOK_REDIRECT = "https://cosaguardo.com/tiktok/callback"
_TIKTOK_SCOPE = "video.upload"

# ⚠️ Gli "state" emessi, con la loro scadenza. Senza questo controllo chiunque
# trovi /tiktok/callback potrebbe far salvare al server il token del PROPRIO
# account TikTok, sovrascrivendo quello di CosaGuardo: la pubblicazione
# continuerebbe a funzionare, ma su un account altrui. Il callback accetta solo
# uno state che il server ha emesso lui.
_tiktok_stati: dict = {}


def _tiktok_pagina(titolo: str, corpo_html: str, codice: int = 200):
    """Una pagina minima nei colori del sito, senza dipendere dai template."""
    return HTMLResponse(f"""<!doctype html>
<html lang="it"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="robots" content="noindex">
<title>{titolo} — CosaGuardo</title>
<style>
 body{{margin:0;min-height:100vh;display:flex;align-items:center;
      justify-content:center;background:#0a0f21;color:#eef1f8;
      font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif}}
 .r{{max-width:30rem;padding:2.5rem;text-align:center}}
 h1{{font-size:1.5rem;margin:0 0 1rem}}
 p{{color:#aab4d4;line-height:1.6;margin:0 0 1.5rem}}
 a.b{{display:inline-block;background:#6ea8fe;color:#0a0f21;font-weight:700;
      text-decoration:none;padding:.9rem 1.8rem;border-radius:.6rem}}
 code{{background:#ffffff14;padding:.15rem .4rem;border-radius:.3rem;
       font-size:.9em;word-break:break-all}}
</style></head>
<body><div class="r"><h1>{titolo}</h1>{corpo_html}</div></body></html>""",
                        status_code=codice)


@app.get("/tiktok/collega", response_class=HTMLResponse)
def tiktok_collega(chiave: str = Query("")):
    """
    Da qui parte l'autorizzazione. Protetta dalla stessa chiave degli altri
    strumenti: non deve poterci arrivare un visitatore qualunque.
    """
    if not _MEDIA_TEMP_TOKEN or not _secrets.compare_digest(chiave or "", _MEDIA_TEMP_TOKEN):
        return _tiktok_pagina("Pagina non disponibile",
                              "<p>Questo indirizzo non è pubblico.</p>", 403)
    if not _TIKTOK_KEY:
        return _tiktok_pagina("Configurazione mancante",
                              "<p>Sul server manca <code>TIKTOK_CLIENT_KEY</code>.</p>", 503)

    import time as _t
    stato = _secrets.token_urlsafe(24)
    # Pulizia degli stati vecchi, cosi' il dizionario non cresce.
    adesso = _t.time()
    for k in [k for k, v in _tiktok_stati.items() if v < adesso]:
        _tiktok_stati.pop(k, None)
    _tiktok_stati[stato] = adesso + 600

    import urllib.parse as _up
    url = "https://www.tiktok.com/v2/auth/authorize/?" + _up.urlencode({
        "client_key": _TIKTOK_KEY,
        "scope": _TIKTOK_SCOPE,
        "response_type": "code",
        "redirect_uri": _TIKTOK_REDIRECT,
        "state": stato,
    })
    return _tiktok_pagina(
        "Collega l'account TikTok",
        "<p>CosaGuardo invierà i video prodotti ogni giorno nella casella "
        "del tuo account TikTok, come bozze. Nulla viene pubblicato "
        "automaticamente: aprirai tu la bozza, sceglierai l'audio e "
        "pubblicherai dall'app.</p>"
        f'<a class="b" href="{url}">Continua su TikTok</a>')


@app.get("/tiktok/callback", response_class=HTMLResponse)
def tiktok_callback(code: str = Query(""), state: str = Query(""),
                    error: str = Query("")):
    """Riceve il codice, lo scambia con i token e li salva."""
    import time as _t
    import urllib.parse as _up, urllib.request as _ur, urllib.error as _ue
    from datetime import datetime as _dt, timezone as _tz, timedelta as _td

    if error:
        return _tiktok_pagina("Autorizzazione annullata",
                              f"<p>TikTok ha risposto: <code>{error}</code></p>", 400)

    scadenza = _tiktok_stati.pop(state, None)
    if not scadenza or scadenza < _t.time():
        return _tiktok_pagina(
            "Richiesta non valida",
            "<p>Questo collegamento è scaduto o non è partito da qui. "
            "Riapri la pagina di collegamento e riprova.</p>", 400)

    if not code:
        return _tiktok_pagina("Codice mancante",
                              "<p>TikTok non ha restituito il codice.</p>", 400)

    dati_post = _up.urlencode({
        "client_key": _TIKTOK_KEY,
        "client_secret": _TIKTOK_SECRET,
        "code": _up.unquote(code),
        "grant_type": "authorization_code",
        "redirect_uri": _TIKTOK_REDIRECT,
    }).encode("utf-8")
    req = _ur.Request("https://open.tiktokapis.com/v2/oauth/token/",
                      data=dati_post, method="POST",
                      headers={"Content-Type": "application/x-www-form-urlencoded"})
    try:
        with _ur.urlopen(req, timeout=60) as r:
            risposta = json.loads(r.read().decode("utf-8"))
    except _ue.HTTPError as e:
        testo = e.read().decode("utf-8", "replace")[:300]
        log.error("tiktok: scambio token fallito: %s", testo)
        return _tiktok_pagina("Scambio non riuscito",
                              f"<p><code>{testo}</code></p>", 502)

    if risposta.get("error"):
        log.error("tiktok: %s", risposta)
        return _tiktok_pagina(
            "Scambio non riuscito",
            f"<p><code>{risposta.get('error_description') or risposta.get('error')}</code></p>",
            502)

    scade = (_dt.now(_tz.utc).replace(tzinfo=None)
             + _td(seconds=int(risposta.get("expires_in", 86400)))
             ).isoformat(timespec="seconds")
    from app.db import salva_token_tiktok
    salva_token_tiktok(risposta.get("open_id", ""), risposta["access_token"],
                       risposta["refresh_token"], scade)
    log.info("tiktok: account collegato (open_id %s)", risposta.get("open_id"))

    return _tiktok_pagina(
        "Account collegato",
        "<p>Da ora i video di CosaGuardo arriveranno nella casella del tuo "
        "account TikTok come bozze. Puoi chiudere questa pagina.</p>")


def _tiktok_access_token() -> str:
    """
    Un access token valido, rinnovandolo se sta per scadere.

    ⚠️ Il refresh token VA RISALVATO. TikTok puo' restituirne uno diverso da
    quello inviato, e in quel caso il vecchio smette di valere: salvando solo
    l'access token, il rinnovo del giorno dopo fallisce.
    """
    import urllib.parse as _up, urllib.request as _ur
    from datetime import datetime as _dt, timezone as _tz, timedelta as _td
    from app.db import leggi_token_tiktok, salva_token_tiktok

    t = leggi_token_tiktok()
    if not t:
        raise RuntimeError("TikTok non collegato: apri /tiktok/collega")

    adesso = _dt.now(_tz.utc).replace(tzinfo=None)
    # Dieci minuti di margine: un token che scade mentre la richiesta e' in
    # volo fallirebbe senza che si capisca perche'.
    if _dt.fromisoformat(t["scade_il"]) - _td(minutes=10) > adesso:
        return t["access_token"]

    dati = _up.urlencode({
        "client_key": _TIKTOK_KEY, "client_secret": _TIKTOK_SECRET,
        "grant_type": "refresh_token", "refresh_token": t["refresh_token"],
    }).encode("utf-8")
    req = _ur.Request("https://open.tiktokapis.com/v2/oauth/token/",
                      data=dati, method="POST",
                      headers={"Content-Type": "application/x-www-form-urlencoded"})
    with _ur.urlopen(req, timeout=60) as r:
        risposta = json.loads(r.read().decode("utf-8"))
    if risposta.get("error"):
        raise RuntimeError(f"rinnovo TikTok fallito: {risposta.get('error_description')}")

    scade = (adesso + _td(seconds=int(risposta.get("expires_in", 86400)))
             ).isoformat(timespec="seconds")
    salva_token_tiktok(risposta.get("open_id", t.get("open_id") or ""),
                       risposta["access_token"],
                       risposta.get("refresh_token") or t["refresh_token"],
                       scade)
    log.info("tiktok: token rinnovato")
    return risposta["access_token"]


def _tiktok_stato(publish_id: str) -> dict:
    """
    Chiede a TikTok com'e' finita davvero.

    ⚠️ Serve perche' l'init risponde SUBITO con un publish_id: a quel punto
    TikTok non ha ancora scaricato il video. Se il download o l'elaborazione
    falliscono, succede dopo, e da noi la riga risulta comunque "pubblicato".
    Senza questa chiamata un fallimento resta invisibile.
    """
    import urllib.request as _ur, urllib.error as _ue
    token = _tiktok_access_token()
    corpo = json.dumps({"publish_id": publish_id}).encode("utf-8")
    req = _ur.Request("https://open.tiktokapis.com/v2/post/publish/status/fetch/",
                      data=corpo, method="POST",
                      headers={"Authorization": f"Bearer {token}",
                               "Content-Type": "application/json; charset=UTF-8"})
    try:
        with _ur.urlopen(req, timeout=60) as r:
            return json.loads(r.read().decode("utf-8"))
    except _ue.HTTPError as e:
        return {"error": {"message": e.read().decode("utf-8", "replace")[:400]}}


# ⚠️ I motivi di scarto che TikTok restituisce in fail_reason, tradotti in
# qualcosa su cui si puo' agire. Quelli non elencati passano cosi' come sono:
# meglio una sigla inglese che "errore sconosciuto".
_TIKTOK_MOTIVI = {
    "picture_size_check_failed":
        "le immagini non rispettano le dimensioni accettate (lato minimo 360px, "
        "massimo 1080x1920 per slide)",
    "file_format_check_failed":
        "formato non accettato: per le foto servono JPEG o WEBP, per i video MP4",
    "photo_pull_failed":
        "TikTok non e' riuscito a scaricare le immagini dall'indirizzo fornito",
    "video_pull_failed":
        "TikTok non e' riuscito a scaricare il video dall'indirizzo fornito",
    "duration_check_failed":    "la durata del video non rientra nei limiti",
    "frame_rate_check_failed":  "il frame rate del video non e' accettato",
    "auth_removed":             "l'autorizzazione TikTok e' stata revocata",
    "spam_risk_too_many_posts": "troppe pubblicazioni ravvicinate: TikTok ha "
                                "bloccato temporaneamente per sospetto spam",
    "spam_risk_user_banned_from_posting":
        "l'account non puo' pubblicare in questo momento",
    "unaudited_client_can_only_post_to_private_accounts":
        "l'app non e' ancora approvata da TikTok e puo' pubblicare solo su "
        "account privati",
}


def _tiktok_attendi_esito(publish_id: str, secondi: int = 60) -> str:
    """
    Aspetta che TikTok dica com'e' finita davvero, e solleva se e' finita male.

    ⚠️ PERCHE' SERVE, ed e' il difetto che ha reso invisibili i caroselli
    mancanti per giorni. L'init risponde SUBITO con un publish_id: a quel punto
    TikTok non ha ancora scaricato niente. Se lo scaricamento o l'elaborazione
    falliscono — formato sbagliato, immagini fuori misura, indirizzo non
    raggiungibile — succede DOPO, in modo asincrono. Noi registravamo
    "tiktok_foto: <publish_id>", Telegram annunciava "TikTok (carosello in
    casella)", e su TikTok non compariva mai niente. Nessun errore da nessuna
    parte.

    `_tiktok_stato` esisteva gia' con questo commento in testa, ma era
    collegata solo a una rotta di diagnostica: nel percorso di pubblicazione
    non la chiamava nessuno.

    ⚠️ Se allo scadere dell'attesa e' ancora in elaborazione NON si solleva:
    potrebbe benissimo andare a buon fine un minuto dopo, e dichiarare un
    fallimento che non c'e' e' peggio del difetto che stiamo correggendo. Si
    registra un avviso nei log e si prosegue.
    """
    import time as _t
    scadenza = _t.monotonic() + max(5, secondi)
    stato = ""
    while True:
        risposta = _tiktok_stato(publish_id) or {}
        dati = risposta.get("data") or {}
        stato = (dati.get("status") or "").upper()

        # Stati terminali buoni: in casella (bozza da pubblicare a mano)
        # oppure pubblicato.
        if stato in ("SEND_TO_USER_INBOX", "PUBLISH_COMPLETE"):
            return stato

        if stato == "FAILED":
            grezzo = (dati.get("fail_reason") or "").strip()
            spiegato = _TIKTOK_MOTIVI.get(grezzo, grezzo or "motivo non indicato")
            raise RuntimeError(f"TikTok ha scartato il contenuto: {spiegato}")

        if _t.monotonic() >= scadenza:
            log.warning("tiktok: %s ancora in stato '%s' dopo %ds — non lo "
                        "dichiaro fallito, potrebbe completarsi dopo",
                        publish_id, stato or "sconosciuto", secondi)
            return stato or "IN_ELABORAZIONE"

        _t.sleep(5)


def _tiktok_carica_bozza(url_video: str) -> str:
    """Manda il video nella casella TikTok come bozza. Restituisce publish_id."""
    import urllib.request as _ur, urllib.error as _ue
    token = _tiktok_access_token()
    corpo = json.dumps({"source_info": {"source": "PULL_FROM_URL",
                                        "video_url": url_video}}).encode("utf-8")
    req = _ur.Request("https://open.tiktokapis.com/v2/post/publish/inbox/video/init/",
                      data=corpo, method="POST",
                      headers={"Authorization": f"Bearer {token}",
                               "Content-Type": "application/json; charset=UTF-8"})
    try:
        with _ur.urlopen(req, timeout=120) as r:
            risposta = json.loads(r.read().decode("utf-8"))
    except _ue.HTTPError as e:
        raise RuntimeError(f"TikTok: {e.read().decode('utf-8','replace')[:300]}")

    errore = (risposta.get("error") or {})
    if errore.get("code") not in ("ok", None, ""):
        # ⚠️ Questo e' l'errore da riconoscere al volo: significa che il
        # dominio da cui TikTok dovrebbe scaricare non e' fra quelli
        # verificati nel portale, e non ha niente a che vedere col video.
        if errore.get("code") == "url_ownership_unverified":
            raise RuntimeError(
                "TikTok rifiuta l'indirizzo: cosaguardo.com non risulta "
                "verificato nel portale sviluppatori per questa app")
        raise RuntimeError(f"TikTok: {errore.get('code')} {errore.get('message','')}")
    return (risposta.get("data") or {}).get("publish_id", "")


# ═══════════════════════════════════════════════════════════════════════════
# YouTube — collegamento del canale e caricamento del video
#
# ⚠️ PERCHE' IL CARICAMENTO E' DIVERSO DA TUTTI GLI ALTRI. Meta e TikTok
# SCARICANO il file da /media-temp: a loro si passa un indirizzo. YouTube no:
# i byte glieli manda il server. Quindi qui il file viene letto dal disco e
# spedito, e il video NON ha bisogno di essere raggiungibile da fuori. E' la
# piattaforma meno fragile delle tre.
#
# ⚠️ IL VIDEO DIVENTA UNO SHORT DA SOLO. Verticale e sotto i tre minuti basta:
# YouTube lo classifica senza che glielo si dica, e l'etichetta "#Shorts" nel
# titolo non serve piu' da un paio d'anni. Metterla a mano nei titoli
# significherebbe solo sporcarli.
# ═══════════════════════════════════════════════════════════════════════════

_YT_CLIENT_ID = os.environ.get("YOUTUBE_CLIENT_ID", "")
_YT_CLIENT_SECRET = os.environ.get("YOUTUBE_CLIENT_SECRET", "")
_YT_REDIRECT = "https://cosaguardo.com/youtube/callback"
_YT_SCOPE = "https://www.googleapis.com/auth/youtube.upload"

# 24 = Entertainment. E' la categoria giusta per contenuti su film e serie, e
# va messa: senza categoryId l'API risponde 400 senza spiegare quale campo
# manca.
_YT_CATEGORIA = os.environ.get("YOUTUBE_CATEGORIA", "24")

# Pubblico o privato alla prima uscita. Si tiene configurabile perche' la
# prima volta conviene "private": si guarda il risultato sul canale e solo
# dopo si passa a public, senza dover ritoccare il codice.
_YT_VISIBILITA = os.environ.get("YOUTUBE_VISIBILITA", "public")

_yt_stati: dict = {}


@app.get("/youtube/collega", response_class=HTMLResponse)
def youtube_collega(chiave: str = Query("")):
    """Da qui parte l'autorizzazione del canale."""
    if not _MEDIA_TEMP_TOKEN or not _secrets.compare_digest(chiave or "", _MEDIA_TEMP_TOKEN):
        return _tiktok_pagina("Pagina non disponibile",
                              "<p>Questo indirizzo non è pubblico.</p>", 403)
    if not _YT_CLIENT_ID or not _YT_CLIENT_SECRET:
        mancanti = [n for n, v in (("YOUTUBE_CLIENT_ID", _YT_CLIENT_ID),
                                   ("YOUTUBE_CLIENT_SECRET", _YT_CLIENT_SECRET)) if not v]
        return _tiktok_pagina(
            "Configurazione mancante",
            f"<p>Sul server manca <code>{'</code> e <code>'.join(mancanti)}</code>.</p>", 503)

    import time as _t, urllib.parse as _up
    stato = _secrets.token_urlsafe(24)
    adesso = _t.time()
    for k in [k for k, v in _yt_stati.items() if v < adesso]:
        _yt_stati.pop(k, None)
    _yt_stati[stato] = adesso + 600

    url = "https://accounts.google.com/o/oauth2/v2/auth?" + _up.urlencode({
        "client_id": _YT_CLIENT_ID,
        "redirect_uri": _YT_REDIRECT,
        "response_type": "code",
        "scope": _YT_SCOPE,
        # ⚠️ QUESTI DUE PARAMETRI SONO TUTTO IL PUNTO DELLA PAGINA.
        # access_type=offline e' cio' che fa restituire un refresh token: senza,
        # si ottiene un access token da un'ora e l'automazione si ferma dopo
        # pranzo. E prompt=consent va messo perche' Google il refresh token lo
        # consegna SOLO alla prima autorizzazione: se un giorno si riautorizza
        # per cambiare canale, senza questo la risposta arriva senza refresh
        # token e il server resta con quello vecchio, che punta al canale
        # sbagliato — e non c'e' nessun errore a dirlo.
        "access_type": "offline",
        "prompt": "consent",
        "state": stato,
    })
    return _tiktok_pagina(
        "Collega il canale YouTube",
        "<p>CosaGuardo caricherà sul canale i video prodotti ogni giorno, "
        "negli orari che decidi tu. Il permesso richiesto è solo quello di "
        "caricare: non può leggere né cancellare nulla di quello che c'è già.</p>"
        "<p>Accedi con l'account che possiede il canale CosaGuardo.</p>"
        f'<a class="b" href="{url}">Continua su Google</a>')


@app.get("/youtube/callback", response_class=HTMLResponse)
def youtube_callback(code: str = Query(""), state: str = Query(""),
                     error: str = Query("")):
    """Riceve il codice, lo scambia con i token e li salva."""
    import time as _t
    import urllib.parse as _up, urllib.request as _ur, urllib.error as _ue
    from datetime import datetime as _dt, timezone as _tz, timedelta as _td

    if error:
        return _tiktok_pagina("Autorizzazione annullata",
                              f"<p>Google ha risposto: <code>{error}</code></p>", 400)

    scadenza = _yt_stati.pop(state, None)
    if not scadenza or scadenza < _t.time():
        return _tiktok_pagina(
            "Richiesta non valida",
            "<p>Questo collegamento è scaduto o non è partito da qui. "
            "Riapri la pagina di collegamento e riprova.</p>", 400)
    if not code:
        return _tiktok_pagina("Codice mancante",
                              "<p>Google non ha restituito il codice.</p>", 400)

    dati_post = _up.urlencode({
        "client_id": _YT_CLIENT_ID, "client_secret": _YT_CLIENT_SECRET,
        "code": code, "grant_type": "authorization_code",
        "redirect_uri": _YT_REDIRECT,
    }).encode("utf-8")
    req = _ur.Request("https://oauth2.googleapis.com/token", data=dati_post,
                      method="POST",
                      headers={"Content-Type": "application/x-www-form-urlencoded"})
    try:
        with _ur.urlopen(req, timeout=60) as r:
            risposta = json.loads(r.read().decode("utf-8"))
    except _ue.HTTPError as e:
        testo = e.read().decode("utf-8", "replace")[:400]
        log.error("youtube: scambio token fallito: %s", testo)
        return _tiktok_pagina("Scambio non riuscito",
                              f"<p><code>{testo}</code></p>", 502)

    # ⚠️ Un refresh token assente non e' un dettaglio: e' il fallimento
    # dell'intera operazione, travestito da successo. Il caricamento di oggi
    # funzionerebbe (l'access token c'e'), e domani si fermerebbe. Meglio
    # dirlo adesso, con scritto cosa controllare.
    if not risposta.get("refresh_token"):
        log.error("youtube: nessun refresh token nella risposta")
        return _tiktok_pagina(
            "Manca il refresh token",
            "<p>Google ha autorizzato ma non ha restituito il <i>refresh "
            "token</i>, quello che permette di andare avanti domani senza "
            "rifare l'accesso.</p>"
            "<p>Succede quando il canale era già stato autorizzato per questa "
            "app. Vai su <code>myaccount.google.com/permissions</code>, "
            "rimuovi CosaGuardo dalla lista e riapri questa pagina.</p>", 502)

    scade = (_dt.now(_tz.utc).replace(tzinfo=None)
             + _td(seconds=int(risposta.get("expires_in", 3600)))
             ).isoformat(timespec="seconds")
    from app.db import salva_token_social
    salva_token_social("youtube", risposta["access_token"],
                       risposta["refresh_token"], scade,
                       extra=json.dumps({"autorizzato_il": _dt.now(_tz.utc)
                                         .replace(tzinfo=None)
                                         .isoformat(timespec="seconds")}))
    log.info("youtube: canale collegato")

    return _tiktok_pagina(
        "Canale collegato",
        "<p>Da ora CosaGuardo può caricare i video sul canale. "
        "Puoi chiudere questa pagina.</p>"
        "<p style='font-size:.85em'>Se fra una settimana i caricamenti si "
        "fermassero, è il segno che la schermata di consenso è rimasta in "
        "stato <i>Testing</i>: va messa in produzione e il canale "
        "riautorizzato una volta sola.</p>")


def _youtube_access_token() -> str:
    """
    Un access token valido, rinnovandolo se sta per scadere.

    ⚠️ L'access token di Google dura un'ora: qui si rinnova praticamente
    sempre, al contrario di TikTok dove dura un giorno. E' normale.

    ⚠️ Il refresh token Google NON ruota — a differenza di TikTok — ma se la
    risposta ne contenesse uno si risalva comunque: costa una riga e copre il
    caso in cui cambino comportamento.
    """
    import urllib.parse as _up, urllib.request as _ur, urllib.error as _ue
    from datetime import datetime as _dt, timezone as _tz, timedelta as _td
    from app.db import leggi_token_social, salva_token_social

    t = leggi_token_social("youtube")
    if not t:
        raise RuntimeError("YouTube non collegato: apri /youtube/collega")

    adesso = _dt.now(_tz.utc).replace(tzinfo=None)
    if _dt.fromisoformat(t["scade_il"]) - _td(minutes=5) > adesso:
        return t["access_token"]

    dati = _up.urlencode({
        "client_id": _YT_CLIENT_ID, "client_secret": _YT_CLIENT_SECRET,
        "grant_type": "refresh_token", "refresh_token": t["refresh_token"],
    }).encode("utf-8")
    req = _ur.Request("https://oauth2.googleapis.com/token", data=dati,
                      method="POST",
                      headers={"Content-Type": "application/x-www-form-urlencoded"})
    try:
        with _ur.urlopen(req, timeout=60) as r:
            risposta = json.loads(r.read().decode("utf-8"))
    except _ue.HTTPError as e:
        testo = e.read().decode("utf-8", "replace")[:300]
        # ⚠️ invalid_grant e' l'unico errore che vale la pena riconoscere: il
        # refresh token non vale piu'. Ha due cause, e il messaggio le dice
        # entrambe perche' richiedono rimedi diversi — una si risolve
        # riautorizzando, l'altra ritorna fra sette giorni se non si sistema
        # la schermata di consenso.
        if "invalid_grant" in testo:
            giorni = _youtube_eta_token(t)
            raise RuntimeError(
                f"YouTube: l'autorizzazione non vale piu' (invalid_grant), "
                f"rilasciata {giorni} giorni fa. Se sono circa sette, la "
                f"schermata di consenso su Google Cloud e' rimasta in stato "
                f"'Testing' e va messa in produzione. Altrimenti e' stata "
                f"revocata a mano. In entrambi i casi: riapri /youtube/collega.")
        raise RuntimeError(f"rinnovo YouTube fallito: {testo}")

    scade = (adesso + _td(seconds=int(risposta.get("expires_in", 3600)))
             ).isoformat(timespec="seconds")
    salva_token_social("youtube", risposta["access_token"],
                       risposta.get("refresh_token") or t["refresh_token"],
                       scade, extra=t.get("extra") or "")
    return risposta["access_token"]


def _youtube_eta_token(t: dict) -> int:
    """Quanti giorni fa e' stata rilasciata l'autorizzazione."""
    from datetime import datetime as _dt, timezone as _tz
    try:
        quando = (json.loads(t.get("extra") or "{}").get("autorizzato_il")
                  or t.get("aggiornato_il"))
        return (_dt.now(_tz.utc).replace(tzinfo=None) - _dt.fromisoformat(quando)).days
    except Exception:
        return -1


def _youtube_titolo_valido(titolo: str) -> str:
    """
    Sistema il titolo invece di farlo rifiutare.

    ⚠️ Due limiti che l'API non spiega quando li viola: cento caratteri, e
    nessun < o >. Un titolo di centoquattro caratteri torna come 400 generico,
    e si finisce a cercare il problema nelle credenziali.
    """
    t = (titolo or "").replace("<", "(").replace(">", ")").strip()
    if len(t) > 100:
        t = t[:97].rstrip() + "..."
    return t or "CosaGuardo"


def _youtube_carica(nome_file: str, titolo: str, descrizione: str) -> str:
    """
    Carica il video e restituisce l'id. Caricamento ripristinabile, due passi.

    ⚠️ PERCHE' DUE PASSI E NON IL MULTIPART. Nel caricamento in un colpo solo
    i metadati viaggiano insieme ai byte, quindi un titolo troppo lungo o una
    categoria sbagliata si scoprono DOPO aver spedito tutto il file. Qui il
    primo passo manda solo i metadati: se qualcosa non va, l'errore torna
    prima di caricare un megabyte.
    """
    import urllib.request as _ur, urllib.error as _ue

    percorso = _MEDIA_TEMP_DIR / nome_file
    if not percorso.is_file():
        raise RuntimeError(f"il file {nome_file} non c'e' piu'")
    byte_totali = percorso.stat().st_size
    token = _youtube_access_token()

    metadati = {
        "snippet": {
            "title": _youtube_titolo_valido(titolo),
            "description": (descrizione or "")[:4900],
            "categoryId": _YT_CATEGORIA,
        },
        "status": {
            "privacyStatus": _YT_VISIBILITA,
            # ⚠️ Obbligatorio. Senza la dichiarazione "non per bambini" il
            # video sale ma YouTube lo tratta come non dichiarato e limita i
            # commenti e i suggerimenti. E' un campo che non si puo' lasciare
            # implicito.
            "selfDeclaredMadeForKids": False,
        },
    }

    # ── passo 1: i metadati, e in risposta l'indirizzo dove spedire i byte ──
    req = _ur.Request(
        "https://www.googleapis.com/upload/youtube/v3/videos"
        "?uploadType=resumable&part=snippet,status",
        data=json.dumps(metadati).encode("utf-8"), method="POST",
        headers={"Authorization": f"Bearer {token}",
                 "Content-Type": "application/json; charset=UTF-8",
                 "X-Upload-Content-Length": str(byte_totali),
                 "X-Upload-Content-Type": "video/*"})
    try:
        with _ur.urlopen(req, timeout=60) as r:
            destinazione = r.headers.get("Location")
    except _ue.HTTPError as e:
        testo = e.read().decode("utf-8", "replace")[:400]
        if "quotaExceeded" in testo:
            raise RuntimeError(
                "YouTube: quota giornaliera esaurita. Un caricamento costa "
                "1600 delle 10000 unita' al giorno, quindi sono sei video: "
                "oggi non ne entrano altri, domani riparte da sola.")
        raise RuntimeError(f"YouTube, metadati rifiutati: {testo}")

    if not destinazione:
        raise RuntimeError("YouTube non ha restituito l'indirizzo di caricamento")

    # ── passo 2: i byte ────────────────────────────────────────────────────
    corpo = percorso.read_bytes()
    req = _ur.Request(destinazione, data=corpo, method="PUT",
                      headers={"Authorization": f"Bearer {token}",
                               "Content-Type": "video/*",
                               "Content-Length": str(byte_totali)})
    try:
        with _ur.urlopen(req, timeout=900) as r:
            risposta = json.loads(r.read().decode("utf-8"))
    except _ue.HTTPError as e:
        raise RuntimeError(
            f"YouTube, caricamento: {e.read().decode('utf-8','replace')[:400]}")

    video_id = risposta.get("id")
    if not video_id:
        raise RuntimeError(f"YouTube: risposta senza id ({str(risposta)[:200]})")
    log.info("youtube: caricato %s (%s byte)", video_id, byte_totali)
    return video_id


@app.get("/youtube/stato", response_class=JSONResponse)
def youtube_stato(chiave: str = Query("")):
    """
    Com'e' messo il collegamento a YouTube, con i perche'.

    ⚠️ Esiste per non ritrovarsi davanti a un booleano. "collegato: false" non
    distingue fra credenziali mancanti sul server, canale mai autorizzato e
    autorizzazione revocata, e sono tre rimedi diversi. E l'eta' del token sta
    qui perche' e' il numero che rivela la trappola dei sette giorni prima che
    si manifesti da sola.
    """
    if not _MEDIA_TEMP_TOKEN or not _secrets.compare_digest(chiave or "", _MEDIA_TEMP_TOKEN):
        raise HTTPException(status_code=403, detail="non autorizzato")
    from app.db import leggi_token_social
    t = leggi_token_social("youtube")
    fuori = {
        "client_id_configurato": bool(_YT_CLIENT_ID),
        "client_secret_configurato": bool(_YT_CLIENT_SECRET),
        "visibilita": _YT_VISIBILITA,
        "categoria": _YT_CATEGORIA,
        "collegato": bool(t),
    }
    if not t:
        fuori["motivo"] = ("canale mai autorizzato: apri /youtube/collega"
                           if _YT_CLIENT_ID else
                           "mancano YOUTUBE_CLIENT_ID / YOUTUBE_CLIENT_SECRET")
        return fuori

    giorni = _youtube_eta_token(t)
    fuori["autorizzato_giorni_fa"] = giorni
    fuori["access_token_scade_il"] = t["scade_il"]
    try:
        _youtube_access_token()
        fuori["rinnovo"] = "ok"
    except Exception as e:
        fuori["rinnovo"] = "fallito"
        fuori["motivo"] = str(e)
    if 5 <= giorni <= 9 and fuori.get("rinnovo") == "ok":
        fuori["nota"] = ("ha superato i sette giorni e funziona: la schermata "
                         "di consenso e' in produzione per davvero")
    return fuori


def _tiktok_carica_foto(url_immagini: list, titolo: str, didascalia: str) -> str:
    """
    Manda un carosello di foto nella casella TikTok. Restituisce publish_id.

    ⚠️ ENDPOINT DIVERSO DA QUELLO DEI VIDEO, e non e' un dettaglio
    burocratico: /inbox/video/init/ accetta solo un video e NON ha un campo
    per il testo, mentre /content/init/ accetta fino a 35 immagini E il
    titolo con la descrizione. Quindi sui caroselli, al contrario dei reel,
    la didascalia parte da sola e non serve incollarla a mano.

    Stesso scope (video.upload) e stessa verifica del dominio dei video:
    non c'e' niente da riconfigurare nel portale.
    """
    import urllib.request as _ur, urllib.error as _ue
    token = _tiktok_access_token()
    corpo = json.dumps({
        "post_info": {
            # 90 e 4000 sono i limiti dichiarati: si tagliano qui, perche'
            # sforare fa fallire tutta la chiamata senza dire quale campo.
            "title": (titolo or "")[:90],
            "description": (didascalia or "")[:4000],
        },
        "source_info": {
            "source": "PULL_FROM_URL",
            "photo_cover_index": 0,     # la cover e' sempre la prima slide
            "photo_images": url_immagini[:35],
        },
        "post_mode": "MEDIA_UPLOAD",    # in casella, non pubblicato
        "media_type": "PHOTO",
    }).encode("utf-8")
    req = _ur.Request("https://open.tiktokapis.com/v2/post/publish/content/init/",
                      data=corpo, method="POST",
                      headers={"Authorization": f"Bearer {token}",
                               "Content-Type": "application/json; charset=UTF-8"})
    try:
        with _ur.urlopen(req, timeout=120) as r:
            risposta = json.loads(r.read().decode("utf-8"))
    except _ue.HTTPError as e:
        raise RuntimeError(f"TikTok foto: {e.read().decode('utf-8','replace')[:300]}")

    errore = (risposta.get("error") or {})
    if errore.get("code") not in ("ok", None, ""):
        if errore.get("code") == "url_ownership_unverified":
            raise RuntimeError(
                "TikTok rifiuta l'indirizzo delle immagini: cosaguardo.com non "
                "risulta verificato nel portale per questa app")
        if errore.get("code") == "app_version_check_failed":
            raise RuntimeError(
                "L'app TikTok sul telefono e' troppo vecchia per ricevere i "
                "caroselli di foto (serve almeno la 31.8): aggiornala")
        raise RuntimeError(f"TikTok foto: {errore.get('code')} {errore.get('message','')}")
    return (risposta.get("data") or {}).get("publish_id", "")


# ═══════════════════════════════════════════════════════════════════════════
# Approvazione settimanale
#
# ⚠️ PERCHE' UNA PAGINA E NON UNA CONVERSAZIONE SU TELEGRAM. Approvare sei
# contenuti a colpi di messaggi significa ricostruire a mano quale risposta si
# riferisce a quale reel, e sbagliarsi una volta vuol dire pubblicare quello
# scartato. Una pagina mostra tutto insieme, con il video che si guarda da li'.
# Telegram serve solo a far arrivare il link.
#
# ⚠️ Il worker cerca solo le righe 'in_attesa'. Una riga 'da_approvare' non
# puo' uscire per errore: non e' una regola da ricordarsi, e' la query che non
# la vede.
# ═══════════════════════════════════════════════════════════════════════════

import html as _html


def _fuso_rome():
    try:
        from zoneinfo import ZoneInfo
        return ZoneInfo("Europe/Rome")
    except Exception:
        return None


def _in_locale(iso_utc: str) -> str:
    """UTC salvato -> ora italiana, per il campo del modulo."""
    from datetime import datetime as _dt, timezone as _tz
    try:
        q = _dt.fromisoformat(iso_utc).replace(tzinfo=_tz.utc)
        tz = _fuso_rome()
        return (q.astimezone(tz) if tz else q).strftime("%Y-%m-%dT%H:%M")
    except Exception:
        return ""


_GIORNI = ["lunedì", "martedì", "mercoledì", "giovedì", "venerdì", "sabato", "domenica"]
_MESI = ["gennaio", "febbraio", "marzo", "aprile", "maggio", "giugno", "luglio",
         "agosto", "settembre", "ottobre", "novembre", "dicembre"]


def _giorno_esteso(iso_utc: str) -> str:
    """
    "lunedì 19 ottobre, 19:30".

    ⚠️ I nomi sono scritti a mano e non presi da strftime: il locale del
    server e' quello di Render, non il tuo, e verrebbero in inglese.
    """
    from datetime import datetime as _dt, timezone as _tz
    try:
        q = _dt.fromisoformat(iso_utc).replace(tzinfo=_tz.utc)
        tz = _fuso_rome()
        if tz:
            q = q.astimezone(tz)
        # Solo l'iniziale del giorno: in italiano il mese resta minuscolo, e
        # text-transform:capitalize del CSS maiuscolava anche quello.
        return (f"{_GIORNI[q.weekday()].capitalize()} {q.day} "
                f"{_MESI[q.month - 1]}, {q.strftime('%H:%M')}")
    except Exception:
        return "data non leggibile"


def _da_locale(testo: str) -> str:
    """
    Ora italiana dal modulo -> UTC da salvare.

    ⚠️ La conversione si fa QUI e non in JavaScript. In JavaScript userebbe il
    fuso del telefono: giusto quasi sempre, sbagliato di un'ora esatta se stai
    approvando da un fuso diverso, e un'ora di scarto su una pubblicazione non
    la noti finche' non e' uscita.
    """
    from datetime import datetime as _dt, timezone as _tz
    try:
        q = _dt.strptime(testo.strip()[:16], "%Y-%m-%dT%H:%M")
        tz = _fuso_rome()
        if tz:
            q = q.replace(tzinfo=tz)
        else:
            q = q.replace(tzinfo=_tz.utc)
        return q.astimezone(_tz.utc).replace(tzinfo=None).isoformat(timespec="seconds")
    except Exception:
        return ""


_APPROVA_CSS = """
 *{box-sizing:border-box}
 body{margin:0;background:#0a0f21;color:#eef1f8;padding:1rem 1rem 7rem;
      font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif}
 .w{max-width:46rem;margin:0 auto}
 h1{font-size:1.3rem;margin:.5rem 0 .25rem}
 .sub{color:#aab4d4;font-size:.9rem;margin:0 0 1.5rem}
 .c{background:#131a35;border:1px solid #ffffff14;border-radius:.8rem;
    padding:1rem;margin-bottom:1rem;display:flex;gap:1rem;align-items:flex-start}
 .c video,.c img{width:96px;height:171px;object-fit:cover;border-radius:.5rem;
    background:#000;flex:0 0 auto}
 .d{flex:1;min-width:0}
 .g{color:#6ea8fe;font-weight:700;font-size:.8rem;letter-spacing:.02em;
    margin:0 0 .35rem}
 .t{font-weight:700;margin:0 0 .4rem;line-height:1.3;font-size:.98rem}
 .m{color:#8e99bd;font-size:.78rem;margin:0 0 .6rem}
 /* ⚠️ Niente max-height. Tagliare la didascalia su una pagina che serve ad
    approvarla e' il modo piu' veloce per far approvare un refuso che si
    vedeva solo scorrendo dentro un riquadro alto cinque righe. */
 .cap{color:#c3cbe6;font-size:.82rem;line-height:1.45;margin:0 0 .8rem;
      white-space:pre-wrap;word-break:break-word}
 label.r{display:inline-flex;align-items:center;gap:.3rem;margin-right:.9rem;
         font-size:.85rem;cursor:pointer}
 input[type=datetime-local]{background:#0a0f21;color:#eef1f8;border:1px solid #ffffff26;
      border-radius:.4rem;padding:.45rem .5rem;font-size:.85rem;margin-bottom:.6rem;
      font-family:inherit;width:100%;max-width:15rem}
 .bar{position:fixed;left:0;right:0;bottom:0;background:#0a0f21f2;
      border-top:1px solid #ffffff1a;padding:1rem;text-align:center;
      backdrop-filter:blur(8px)}
 button{background:#6ea8fe;color:#0a0f21;font-weight:700;border:0;
        padding:.9rem 2rem;border-radius:.6rem;font-size:1rem;cursor:pointer;
        font-family:inherit}
 .vuoto{color:#aab4d4;text-align:center;padding:4rem 1rem}
 a{color:#6ea8fe}
"""


def _approva_pagina(corpo: str, codice: int = 200):
    return HTMLResponse(f"""<!doctype html>
<html lang="it"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="robots" content="noindex">
<title>Approvazione — CosaGuardo</title>
<style>{_APPROVA_CSS}</style></head>
<body><div class="w">{corpo}</div></body></html>""", status_code=codice)


def _approva_autorizza(chiave: str):
    if not _MEDIA_TEMP_TOKEN or not _secrets.compare_digest(chiave or "", _MEDIA_TEMP_TOKEN):
        raise HTTPException(status_code=403, detail="non autorizzato")


@app.get("/approva", response_class=HTMLResponse)
def approva_elenco(chiave: str = Query("")):
    """La lista dei contenuti in attesa del tuo ok."""
    _approva_autorizza(chiave)
    from app.db import lista_da_approvare

    righe = lista_da_approvare()
    if not righe:
        return _approva_pagina(
            '<div class="vuoto"><h1>Niente da approvare</h1>'
            '<p>Quando arriva la prossima infornata la trovi qui.</p></div>')

    e = _html.escape
    pezzi = [f"<h1>{len(righe)} contenut{'o' if len(righe)==1 else 'i'} da approvare</h1>",
             '<p class="sub">Sono già selezionati tutti. Togli quelli che non '
             'vanno e correggi gli orari se serve.</p>',
             f'<form method="post" action="/approva">'
             f'<input type="hidden" name="chiave" value="{e(chiave)}">']

    for r in righe:
        try:
            nomi = json.loads(r["media"])
        except Exception:
            nomi = []
        try:
            extra = json.loads(r.get("extra") or "{}")
        except Exception:
            extra = {}

        primo = nomi[0] if nomi else ""
        if primo.lower().endswith((".mp4", ".mov")):
            anteprima = (f'<video controls playsinline preload="metadata" '
                         f'src="/media-temp/{e(primo)}"></video>')
        elif primo:
            anteprima = f'<img src="/media-temp/{e(primo)}" alt="">'
        else:
            anteprima = '<img alt="">'

        titolo = extra.get("titolo_youtube") or (r["didascalia"] or "").strip().splitlines()[0][:70]
        piu = f" +{len(nomi)-1}" if len(nomi) > 1 else ""
        i = r["id"]
        pezzi.append(f"""<div class="c">{anteprima}<div class="d">
  <p class="g">{e(_giorno_esteso(r['pubblicare_il']))}</p>
  <p class="t">{e(titolo)}</p>
  <p class="m">{e(r['formato'])}{piu} · {e(r['piattaforme'].replace(',', ' · '))}</p>
  <p class="cap">{e(r['didascalia'] or '')}</p>
  <input type="datetime-local" name="quando_{i}" value="{_in_locale(r['pubblicare_il'])}">
  <div>
    <label class="r"><input type="radio" name="azione_{i}" value="approva" checked> Pubblica</label>
    <label class="r"><input type="radio" name="azione_{i}" value="scarta"> Scarta</label>
    <label class="r"><input type="radio" name="azione_{i}" value="dopo"> Decido dopo</label>
  </div>
</div></div>""")

    pezzi.append('</div><div class="bar"><button type="submit">Conferma</button></div></form>')
    return _approva_pagina("".join(pezzi))


@app.post("/approva", response_class=HTMLResponse)
async def approva_conferma(request: Request):
    """
    Applica le scelte.

    ⚠️ Si leggono i campi del modulo e non un elenco di id passato a parte: un
    id arrivato da fuori non puo' far approvare una riga che non era in
    attesa, perche' approva_post ammette solo la transizione da
    'da_approvare'. Lo stesso vale per lo scarto.
    """
    modulo = await request.form()
    _approva_autorizza(modulo.get("chiave", ""))
    from app.db import approva_post, annulla_post, lista_da_approvare

    in_attesa = {r["id"]: r for r in lista_da_approvare()}
    approvati, scartati, saltati, problemi = [], [], 0, []

    for chiave_campo, valore in modulo.items():
        if not chiave_campo.startswith("azione_"):
            continue
        try:
            i = int(chiave_campo[7:])
        except ValueError:
            continue
        if i not in in_attesa:
            # Riga sparita mentre la pagina era aperta: lo si dice invece di
            # fingere che sia andata.
            problemi.append(f"la riga {i} non era piu' in attesa di approvazione")
            continue

        if valore == "scarta":
            scartati.append(i) if annulla_post(i) else problemi.append(
                f"la riga {i} non si e' potuta scartare")
        elif valore == "approva":
            quando = _da_locale(modulo.get(f"quando_{i}", ""))
            if not quando:
                problemi.append(f"la riga {i} aveva un orario illeggibile: lasciata in sospeso")
                continue
            if approva_post(i, quando):
                approvati.append((i, quando))
            else:
                problemi.append(f"la riga {i} non si e' potuta approvare")
        else:
            saltati += 1

    e = _html.escape
    pezzi = ["<h1>Fatto</h1>"]
    if approvati:
        pezzi.append(f'<p class="sub">{len(approvati)} in uscita:</p><ul class="sub">')
        for i, q in sorted(approvati, key=lambda x: x[1]):
            r = in_attesa[i]
            t = (json.loads(r.get("extra") or "{}").get("titolo_youtube")
                 or (r["didascalia"] or "").splitlines()[0][:60])
            pezzi.append(f"<li>{e(_giorno_esteso(q))} — {e(t)}</li>")
        pezzi.append("</ul>")
    if scartati:
        pezzi.append(f'<p class="sub">{len(scartati)} scartat{"o" if len(scartati)==1 else "i"}.</p>')
    if saltati:
        pezzi.append(f'<p class="sub">{saltati} lasciat{"a" if saltati==1 else "e"} '
                     f'in sospeso: {"la ritrovi" if saltati==1 else "le ritrovi"} qui.</p>')
    if problemi:
        pezzi.append('<p class="sub">⚠️ ' + "<br>".join(e(p) for p in problemi) + "</p>")
    if not (approvati or scartati or saltati or problemi):
        pezzi.append('<p class="sub">Non c\'era niente da fare.</p>')

    chiave = modulo.get("chiave", "")
    pezzi.append(f'<p><a href="/approva?chiave={e(chiave)}">Torna alla lista</a></p>')
    return _approva_pagina("".join(pezzi))


@app.post("/approva/avvisa", response_class=JSONResponse)
def approva_avvisa(x_media_token: str = Header(None)):
    """
    Manda su Telegram il link all'approvazione. Lo chiama il PC a fine invio.

    ⚠️ Restituisce il motivo, non solo un booleano: se il messaggio non parte
    le cause sono tre (token assente, chat id assente, Telegram che rifiuta) e
    hanno rimedi diversi.
    """
    _media_temp_autorizza(x_media_token)
    from app.db import lista_da_approvare
    righe = lista_da_approvare()
    if not righe:
        return {"inviato": False, "motivo": "non c'e' niente da approvare"}

    link = f"https://cosaguardo.com/approva?chiave={_MEDIA_TEMP_TOKEN}"
    primo = _giorno_esteso(righe[0]["pubblicare_il"])
    ultimo = _giorno_esteso(righe[-1]["pubblicare_il"])
    quanti = len(righe)
    testo = (f"<b>{quanti} contenut{'o pronto' if quanti == 1 else 'i pronti'}</b>\n"
             f"Da {_tg_scappa(primo)} a {_tg_scappa(ultimo)}\n\n"
             f'<a href="{link}">Apri per approvare</a>')
    ok, motivo = _notifica_dettaglio(testo)
    return {"inviato": ok, "motivo": motivo, "da_approvare": len(righe)}


# ═══════════════════════════════════════════════════════════════════════════
# API v1 — usata dall'app iOS nativa
#
# ⚠️ PERCHE' IL PREFISSO DI VERSIONE. Una volta che l'app e' sull'App Store non
# si puo' obbligare nessuno ad aggiornarla: cambiare la forma di una risposta
# romperebbe le versioni gia' installate. Con /api/v1/ si aggiunge una v2 e si
# lascia la v1 in piedi.
# REGOLA: in v1 si aggiungono campi, non si rinominano ne' si tolgono.
#
# ⚠️ Queste rotte sono sotto _EDGE_PROTECTED_PREFIXES: stessi dati delle
# schede, stessa protezione.
# ═══════════════════════════════════════════════════════════════════════════

@app.get("/api/v1/health", response_class=JSONResponse)
def api_health():
    """Verifica che il server risponda. Usata dall'app all'avvio."""
    return {"ok": True, "version": "v1"}


def _api_titolo_snello(rec: dict) -> dict:
    """
    Riduce un titolo ai campi che servono all'app.

    Non si rimanda il dict grezzo del motore: contiene campi interni che
    cambiano con l'algoritmo, e la forma di una risposta v1 non deve cambiare.
    Questa funzione e' il contratto.
    """
    # ⚠️ Il motore restituisce poster_path (il frammento TMDb, es. "/abc.jpg"),
    # non un URL completo: senza ricomporlo l'app mostra solo segnaposto grigi.
    # Stessa larghezza w500 delle schede.
    poster = rec.get("poster_url") or ""
    if not poster:
        fr = rec.get("poster_path") or ""
        if fr:
            poster = f"https://image.tmdb.org/t/p/w500{fr}"

    backdrop = rec.get("backdrop_url") or ""
    if not backdrop:
        fr = rec.get("backdrop_path") or ""
        if fr:
            backdrop = f"https://image.tmdb.org/t/p/w780{fr}"

    # L'anno puo' arrivare da release_date (film) o first_air_date (serie).
    data = rec.get("release_date") or rec.get("first_air_date") or ""
    anno = data[:4] if len(data) >= 4 else None

    # I generi arrivano gia' come nomi da movie_genre_ids_to_names; se per
    # qualche percorso arrivassero come id numerici, meglio ometterli che
    # mostrare "28, 878" all'utente.
    generi = rec.get("genres") or []
    if generi and not isinstance(generi[0], str):
        generi = []

    return {
        # ⚠️ Il motore delle serie produce `tv_id`, quello dei film `movie_id`:
        # solo alcuni percorsi riempiono `tmdb_id`. Senza questi ripieghi, per
        # le serie il campo usciva `null` — e in Modelli.swift `tmdbId` non e'
        # opzionale, quindi falliva la decodifica dell'INTERA risposta e l'app
        # mostrava "Risposta non comprensibile dal server" invece dei consigli.
        "tmdb_id":      rec.get("tmdb_id") or rec.get("tv_id") or rec.get("movie_id"),
        "title":        rec.get("title") or "",
        "year":         anno,
        "poster_url":   poster,
        "backdrop_url": backdrop,
        "vote_average": rec.get("vote_average"),
        "overview":     rec.get("overview") or "",
        "content_type": rec.get("content_type") or "movie",
        "genres":       generi,
        "platforms":    rec.get("platforms") or [],
        "why":          rec.get("why") or rec.get("explanation") or "",
    }


def _api_semi_riconosciuti(semi) -> list:
    """
    I titoli-seme riconosciuti, come semplici stringhe.

    ⚠️ Il motore li restituisce come oggetti con tmdb_id, generi e decine di
    keyword: roba interna, pesante da trasmettere e soggetta a cambiare con
    l'algoritmo. All'app serve solo sapere QUALI titoli sono stati capiti.
    """
    fuori = []
    for s in semi or []:
        if isinstance(s, str):
            if s.strip():
                fuori.append(s.strip())
        elif isinstance(s, dict):
            t = (s.get("title") or s.get("original_title") or "").strip()
            if t:
                fuori.append(t)
    return fuori


@app.get("/api/v1/recommend", response_class=JSONResponse)
def api_recommend(
    request: Request,
    content_type: str = Query("movie"),
    titles: str = Query("", description="Titoli separati da |"),
):
    """
    Consigli a partire da 2-3 titoli. Equivalente JSON di GET /recommend.

    ⚠️ LENTA SENZA CACHE: ~4-5s per una combinazione mai vista. La cache e' la
    stessa del sito, quindi le combinazioni gia' richieste dal web tornano
    istantanee. L'app deve mostrare un'attesa esplicita.
    """
    seed_titles = [t.strip() for t in titles.split("|") if t.strip()][:6]
    if not seed_titles:
        return {"recommendations": [], "resolved_seeds": [], "missing_titles": [],
                "error": "nessun titolo fornito"}

    import hashlib as _hl
    _ALGO_VERSION = "movie-tmdb-v7"
    _base = "|".join(sorted(t.lower() for t in seed_titles)) + content_type + _ALGO_VERSION

    # Chiave del SITO: identica a quella di /recommend, cosi' una combinazione
    # gia' cercata dal web torna istantanea anche all'app.
    _cache_key = _hl.md5(_base.encode()).hexdigest()

    # ⚠️ Chiave SEPARATA per quello che salva l'app. Il sito, su cache hit,
    # passa il contenuto direttamente al suo template, quindi li' dentro
    # devono esserci le raccomandazioni ARRICCHITE (locandina, stato visto,
    # preferito). L'app ha solo la forma grezza del motore: salvarla sotto la
    # chiave del sito riempirebbe le pagine web di card incomplete.
    _cache_key_app = _hl.md5(("app-v1:" + _base).encode()).hexdigest()

    cached = get_search_cache(_cache_key)
    if cached:
        return {
            "recommendations": [_api_titolo_snello(r) for r in cached.get("recommendations", [])],
            "resolved_seeds":  _api_semi_riconosciuti(cached.get("resolved_seeds", [])),
            "missing_titles":  cached.get("missing_titles", []),
            "cached": True,
        }

    # Cache dell'app: gia' nella forma finale, si restituisce com'e'.
    pronta = get_search_cache(_cache_key_app)
    if pronta and pronta.get("recommendations"):
        return {**pronta, "cached": True}

    try:
        if content_type == "tv":
            result = recommend_tv_from_seed_titles(seed_titles)
        else:
            result = recommend_from_seed_titles(seed_titles, top_k=10, per_seed_limit=30)
    except Exception as e:
        log.exception("api_recommend fallita: %s", e)
        raise HTTPException(status_code=500, detail="motore consigli non disponibile")

    risposta = {
        "recommendations": [_api_titolo_snello(r) for r in result.get("recommendations", [])],
        "resolved_seeds":  _api_semi_riconosciuti(result.get("resolved_seeds", [])),
        "missing_titles":  result.get("missing_titles", []),
    }

    # ⚠️ Il risultato NON veniva salvato: una combinazione nuova costava 4-5
    # secondi, e rifacendola il giorno dopo ne costava altri 4-5. Ora la
    # seconda volta e' istantanea. Si salva solo se c'e' qualcosa: mettere in
    # cache una lista vuota significherebbe ripeterla per 24 ore.
    if risposta["recommendations"]:
        try:
            save_search_cache(_cache_key_app, risposta)
        except Exception as e:
            log.warning("api_recommend: cache non salvata: %s", e)

    return {**risposta, "cached": False}


# ═══════════════════════════════════════════════════════════════════════════
# Autenticazione dell'app nativa — /api/v1/auth/
#
# L'app manda il token in ogni chiamata come "Authorization: Bearer <token>".
# Non si usano i cookie di sessione del sito: in URLSession sono fragili, non
# si controlla la scadenza e non c'e' modo di disconnettere un solo
# dispositivo.
# ═══════════════════════════════════════════════════════════════════════════

def _utente_da_richiesta(request: Request):
    """
    L'utente autenticato dal token, o None.

    Legge solo l'intestazione Authorization: la sessione web non c'entra, e
    accettarla anche qui renderebbe l'API raggiungibile da un browser con un
    cookie valido — cioe' vulnerabile a richieste da altri siti.
    """
    intestazione = request.headers.get("authorization", "")
    if not intestazione.lower().startswith("bearer "):
        return None
    return utente_da_api_token(intestazione[7:].strip())


def _richiedi_utente(request: Request):
    """Come sopra, ma solleva 401 se non autenticato."""
    u = _utente_da_richiesta(request)
    if not u:
        raise HTTPException(status_code=401, detail="autenticazione richiesta")
    return u


def _dati_utente(u) -> dict:
    """I dati dell'utente da restituire all'app. Mai la password."""
    def campo(nome):
        try:
            return u[nome]
        except (KeyError, IndexError, TypeError):
            return None
    return {
        "id":            campo("id"),
        "email":         campo("email"),
        "nome":          campo("first_name") or "",
        "cognome":       campo("last_name") or "",
        "data_nascita":  campo("birth_date") or "",
        # L'app deve sapere se mancano i consensi: un account creato altrove
        # potrebbe essere in attesa di completamento.
        "profilo_completo": not needs_onboarding(campo("id")),
    }


@app.post("/api/v1/auth/registrazione", response_class=JSONResponse)
def api_registrazione(
    request: Request,
    email: str = Body(..., embed=True),
    password: str = Body(..., embed=True),
    nome: str = Body("", embed=True),
    cognome: str = Body("", embed=True),
    data_nascita: str = Body("", embed=True),
    accetta_privacy: bool = Body(False, embed=True),
    accetta_termini: bool = Body(False, embed=True),
    accetta_eta: bool = Body(False, embed=True),
    dispositivo: str = Body("", embed=True),
):
    """
    Registrazione dall'app.

    ⚠️ Le validazioni sono LE STESSE di /register, non una versione ridotta:
    se l'app fosse piu' permissiva del sito, diventerebbe il percorso per
    aggirare i controlli su eta' e consensi.
    """
    email = (email or "").strip().lower()
    if not email or "@" not in email:
        raise HTTPException(status_code=400, detail="Email non valida.")
    if len(password or "") < 8:
        raise HTTPException(status_code=400, detail="La password deve avere almeno 8 caratteri.")
    if not nome.strip():
        raise HTTPException(status_code=400, detail="Inserisci il tuo nome.")
    if not cognome.strip():
        raise HTTPException(status_code=400, detail="Inserisci il tuo cognome.")

    from datetime import date
    try:
        bd = date.fromisoformat((data_nascita or "").strip())
        oggi = date.today()
        eta = oggi.year - bd.year - ((oggi.month, oggi.day) < (bd.month, bd.day))
    except ValueError:
        raise HTTPException(status_code=400, detail="Data di nascita non valida.")
    if eta < 16:
        raise HTTPException(status_code=400, detail="Devi avere almeno 16 anni per usare CosaGuardo.")

    if not accetta_privacy:
        raise HTTPException(status_code=400, detail="Devi accettare la Privacy Policy.")
    if not accetta_termini:
        raise HTTPException(status_code=400, detail="Devi accettare i Termini di Servizio.")
    if not accetta_eta:
        raise HTTPException(status_code=400, detail="Devi dichiarare di avere almeno 16 anni.")

    if get_user_by_email(email):
        raise HTTPException(status_code=409, detail="Esiste gia' un account con questa email.")

    try:
        user_id = create_user(
            email, password,
            first_name=nome.strip(),
            last_name=cognome.strip(),
            birth_date=data_nascita.strip(),
            # L'origine di chi si registra dall'app: compare nella colonna
            # origine dell'export, insieme a quelle del sito.
            signup_source="ios",
        )
    except Exception as e:
        log.exception("api_registrazione fallita: %s", e)
        raise HTTPException(status_code=500, detail="Registrazione non riuscita. Riprova.")

    utente = get_user_by_id(user_id)
    return {"token": crea_api_token(user_id, dispositivo), "utente": _dati_utente(utente)}


@app.post("/api/v1/auth/login", response_class=JSONResponse)
def api_login(
    request: Request,
    email: str = Body(..., embed=True),
    password: str = Body(..., embed=True),
    dispositivo: str = Body("", embed=True),
):
    """
    Accesso con email e password.

    ⚠️ La risposta a credenziali sbagliate e' IDENTICA che l'email esista o
    no. Distinguere i due casi trasformerebbe questo endpoint in un modo per
    verificare quali indirizzi sono registrati, e un'API pubblica si
    interroga in massa molto piu' facilmente di un modulo web.
    """
    email = (email or "").strip().lower()
    utente = verify_user(email, password or "")
    if not utente:
        raise HTTPException(status_code=401, detail="Email o password non corretti.")

    return {"token": crea_api_token(utente["id"], dispositivo),
            "utente": _dati_utente(utente)}


# ═══════════════════════════════════════════════════════════════════════════
# Sign in with Apple
#
# ⚠️ OBBLIGATORIO se l'app offre un altro accesso social (linea guida 4.8).
# L'app manda l'identity_token firmato da Apple; qui si verifica la firma
# contro le chiavi pubbliche di Apple e se ne estraggono identificativo ed
# email. NON ci si fida del token senza verificarlo: chiunque potrebbe
# costruirne uno e accedere come un altro utente.
# ═══════════════════════════════════════════════════════════════════════════

_APPLE_CHIAVI_URL = "https://appleid.apple.com/auth/keys"
_apple_chiavi_cache = {"dati": None, "scadenza": 0.0}


def _apple_chiavi():
    """
    Le chiavi pubbliche di Apple, con cache di un'ora.

    Apple le ruota: scaricarle a ogni accesso sarebbe uno spreco, tenerle per
    sempre significherebbe rifiutare accessi legittimi dopo una rotazione.
    """
    import time
    import requests
    if _apple_chiavi_cache["dati"] and time.time() < _apple_chiavi_cache["scadenza"]:
        return _apple_chiavi_cache["dati"]

    r = requests.get(_APPLE_CHIAVI_URL, timeout=8)
    r.raise_for_status()
    dati = r.json()
    _apple_chiavi_cache["dati"] = dati
    _apple_chiavi_cache["scadenza"] = time.time() + 3600
    return dati


def _verifica_token_apple(identity_token: str) -> dict:
    """
    Verifica la firma e restituisce il contenuto del token.

    Solleva HTTPException 401 se il token non e' valido: l'app non deve poter
    distinguere fra token scaduto, firma sbagliata e destinatario errato,
    perche' sono tutti casi in cui l'accesso non va concesso.
    """
    import jwt
    from jwt import PyJWKClient

    if not identity_token:
        raise HTTPException(status_code=401, detail="Token Apple mancante.")

    atteso = os.environ.get("APPLE_BUNDLE_ID", "com.cosaguardo.ios.CosaGuardo")

    try:
        intestazione = jwt.get_unverified_header(identity_token)
        chiavi = _apple_chiavi()
        chiave = next((k for k in chiavi.get("keys", [])
                       if k.get("kid") == intestazione.get("kid")), None)
        if not chiave:
            raise HTTPException(status_code=401, detail="Accesso Apple non riuscito.")

        from jwt.algorithms import RSAAlgorithm
        import json as _json
        pubblica = RSAAlgorithm.from_jwk(_json.dumps(chiave))

        contenuto = jwt.decode(
            identity_token,
            key=pubblica,
            algorithms=["RS256"],
            # audience: il token deve essere stato emesso PER la nostra app.
            # Senza questo controllo, un token valido di un'altra app
            # permetterebbe di accedere qui.
            audience=atteso,
            issuer="https://appleid.apple.com",
        )
        return contenuto

    except HTTPException:
        raise
    except Exception as e:
        log.warning("verifica token Apple fallita: %s", e)
        raise HTTPException(status_code=401, detail="Accesso Apple non riuscito.")


@app.post("/api/v1/auth/apple", response_class=JSONResponse)
def api_auth_apple(
    request: Request,
    identity_token: str = Body(..., embed=True),
    nome: str = Body("", embed=True),
    cognome: str = Body("", embed=True),
    dispositivo: str = Body("", embed=True),
):
    """
    Accesso con Apple.

    ⚠️ nome e cognome arrivano SOLO alla primissima autorizzazione: Apple non
    li rimanda piu' agli accessi successivi. Vanno quindi salvati subito, e
    agli accessi seguenti si usa quello che c'e' gia' sul record.
    """
    contenuto = _verifica_token_apple(identity_token)

    apple_id = contenuto.get("sub") or ""
    email = (contenuto.get("email") or "").strip().lower()
    if not apple_id:
        raise HTTPException(status_code=401, detail="Accesso Apple non riuscito.")

    # 1. Gia' collegato a questo identificativo: e' l'unico dato stabile.
    utente = get_user_by_apple_id(apple_id)

    # 2. Altrimenti, se l'email corrisponde a un account esistente, si collega
    #    invece di creare un doppione.
    if not utente and email:
        utente = get_user_by_email(email)
        if utente:
            collega_apple_id(utente["id"], apple_id)

    # 3. Altrimenti si crea.
    if not utente:
        if not email:
            # Senza email e senza account esistente non c'e' modo di creare
            # un profilo utilizzabile.
            raise HTTPException(status_code=400,
                                detail="Apple non ha condiviso l'email. Riprova consentendo la condivisione.")
        try:
            uid = create_user(
                email, secrets.token_hex(32),
                first_name=nome.strip(),
                last_name=cognome.strip(),
                # ⚠️ Come il percorso Google sul sito: mancano consensi e data
                # di nascita, quindi l'account resta da completare.
                onboarding_done=False,
                signup_source="ios-apple",
            )
            collega_apple_id(uid, apple_id)
            utente = get_user_by_id(uid)
        except Exception as e:
            log.exception("creazione utente Apple fallita: %s", e)
            raise HTTPException(status_code=500, detail="Registrazione non riuscita.")

    return {"token": crea_api_token(utente["id"], dispositivo),
            "utente": _dati_utente(utente)}


@app.post("/api/v1/auth/completa-profilo", response_class=JSONResponse)
def api_completa_profilo(
    request: Request,
    nome: str = Body("", embed=True),
    cognome: str = Body("", embed=True),
    data_nascita: str = Body("", embed=True),
    accetta_privacy: bool = Body(False, embed=True),
    accetta_termini: bool = Body(False, embed=True),
    accetta_eta: bool = Body(False, embed=True),
    content_pref: str = Body("", embed=True),
    platforms: list = Body([], embed=True),
):
    """
    Completa un account creato con Apple o Google, che nasce senza consensi,
    data di nascita e preferenze.

    ⚠️ Raccoglie gli STESSI campi della pagina /completa-profilo del sito,
    preferenza contenuto e piattaforme comprese: erano gia' li' e alimentano
    i consigli personalizzati. Chiederli dopo, quando l'utente non capisce a
    cosa servono, funziona molto peggio che nel momento in cui ha appena
    scelto di entrare.

    ⚠️ Stesse identiche validazioni della pagina /completa-profilo. Se l'app
    fosse piu' permissiva diventerebbe il percorso per aggirare i controlli
    su eta' e consensi — e sono proprio quelli la ragione per cui la pagina
    esiste.
    """
    utente = _richiedi_utente(request)
    uid = utente["id"]

    # Nome e cognome possono arrivare gia' da Apple: se il record li ha, non
    # si obbliga a riscriverli.
    def esistente(campo):
        try:
            return (utente[campo] or "").strip()
        except (KeyError, IndexError, TypeError):
            return ""

    nome_finale = nome.strip() or esistente("first_name")
    cognome_finale = cognome.strip() or esistente("last_name")

    if not nome_finale:
        raise HTTPException(status_code=400, detail="Inserisci il tuo nome.")
    if not cognome_finale:
        raise HTTPException(status_code=400, detail="Inserisci il tuo cognome.")

    from datetime import date
    try:
        bd = date.fromisoformat((data_nascita or "").strip())
        oggi = date.today()
        eta = oggi.year - bd.year - ((oggi.month, oggi.day) < (bd.month, bd.day))
    except ValueError:
        raise HTTPException(status_code=400, detail="Data di nascita non valida.")
    if eta < 16:
        raise HTTPException(status_code=400,
                            detail="Devi avere almeno 16 anni per usare CosaGuardo.")

    if not accetta_privacy:
        raise HTTPException(status_code=400, detail="Devi accettare la Privacy Policy.")
    if not accetta_termini:
        raise HTTPException(status_code=400, detail="Devi accettare i Termini di Servizio.")
    if not accetta_eta:
        raise HTTPException(status_code=400, detail="Devi dichiarare di avere almeno 16 anni.")

    try:
        complete_onboarding(uid, nome_finale, cognome_finale, data_nascita.strip())
    except Exception as e:
        log.exception("api_completa_profilo fallita per %s: %s", uid, e)
        raise HTTPException(status_code=500, detail="Salvataggio non riuscito.")

    # Preferenze: NON dentro il try sopra. Se fallisse il salvataggio delle
    # piattaforme, l'account resterebbe senza consensi pur avendoli dati —
    # e l'utente si ritroverebbe a rifare tutto. Qui invece il profilo e'
    # gia' valido e si perde solo una personalizzazione.
    if content_pref or platforms:
        try:
            scelte = [str(p) for p in (platforms or []) if str(p).strip()][:10]
            save_user_onboarding(uid, (content_pref or "both").strip(), scelte)
        except Exception as e:
            log.warning("api_completa_profilo: preferenze non salvate uid=%s: %s", uid, e)

    try:
        _prefetch_daily_recs_async(uid)
    except Exception as e:
        log.debug("api_completa_profilo: prefetch fallito uid=%s: %s", uid, e)

    return {"utente": _dati_utente(get_user_by_id(uid))}


@app.get("/api/v1/auth/io", response_class=JSONResponse)
def api_io(request: Request):
    """Dati dell'utente corrente. L'app la usa all'avvio per sapere se il
    token salvato nel portachiavi vale ancora."""
    return {"utente": _dati_utente(_richiedi_utente(request))}


@app.post("/api/v1/auth/esci", response_class=JSONResponse)
def api_esci(request: Request):
    """Disconnette QUESTO dispositivo. Gli altri restano collegati."""
    intestazione = request.headers.get("authorization", "")
    if intestazione.lower().startswith("bearer "):
        revoca_api_token(intestazione[7:].strip())
    # Si risponde ok comunque: un token gia' invalido non e' un errore da
    # mostrare a chi sta uscendo.
    return {"ok": True}


@app.delete("/api/v1/auth/account", response_class=JSONResponse)
def api_elimina_account(request: Request):
    """
    Cancella l'account e tutti i dati collegati.

    ⚠️ OBBLIGATORIO. Apple richiede che un'app che permette di creare un
    account permetta anche di cancellarlo dall'app stessa: una pagina che
    spiega come fare richiesta non basta.
    """
    utente = _richiedi_utente(request)
    uid = utente["id"]
    try:
        revoca_token_utente(uid)
        eliminate = delete_user_completely(uid)
        log.warning("app: eliminato account id=%s righe=%s", uid, eliminate)
    except Exception as e:
        log.exception("api_elimina_account fallita per %s: %s", uid, e)
        raise HTTPException(status_code=500, detail="Eliminazione non riuscita.")
    return {"ok": True}


# ═══════════════════════════════════════════════════════════════════════════
# Raccolta personale — /api/v1/raccolta
#
# ⚠️ user_title_state e' indicizzata per TITOLO, non per tmdb_id: e' come
# nasce il sito e non la si cambia qui. Quindi l'app manda titolo E tipo, non
# solo l'id. In lettura si usa _enrich_titles_with_posters, la stessa funzione
# di /la-mia-raccolta, che risale a locandina e tmdb_id partendo dal titolo:
# duplicare quella logica porterebbe a due raccolte che col tempo divergono.
# ═══════════════════════════════════════════════════════════════════════════

@app.get("/api/v1/raccolta", response_class=JSONResponse)
def api_raccolta(request: Request):
    """Visti e preferiti dell'utente, con locandine."""
    utente = _richiedi_utente(request)
    uid = utente["id"]

    try:
        visti = _enrich_titles_with_posters(get_seen_titles_full(uid))
    except Exception as e:
        log.warning("api_raccolta: visti falliti uid=%s: %s", uid, e)
        visti = []

    try:
        preferiti = _enrich_titles_with_posters(get_liked_states_by_user(uid))
    except Exception as e:
        log.warning("api_raccolta: preferiti falliti uid=%s: %s", uid, e)
        preferiti = []

    # ⚠️ Solo i film. Le serie hanno la loro watchlist in
    # user_series_tracking (stato 'watchlist'), che porta anche la stagione:
    # mescolarle qui darebbe all'app due watchlist per lo stesso titolo.
    try:
        da_vedere = _enrich_titles_with_posters(
            get_watchlist_titles_full(uid, content_type="movie"))
    except Exception as e:
        log.warning("api_raccolta: watchlist film fallita uid=%s: %s", uid, e)
        da_vedere = []

    # Le serie in watchlist vengono dalla LORO tabella, dove hanno gia'
    # tmdb_id e locandina salvati al momento del track: niente da risolvere.
    try:
        for r in list_series_tracking(uid, "watchlist"):
            d = dict(r)
            da_vedere.append({
                "tmdb_id":      d.get("tmdb_id"),
                "title":        d.get("title") or "",
                "content_type": "tv",
                "poster_url":   d.get("poster_url") or "",
                "updated_at":   d.get("updated_at") or "",
            })
        da_vedere.sort(key=lambda x: x.get("updated_at") or "", reverse=True)
    except Exception as e:
        log.warning("api_raccolta: watchlist serie fallita uid=%s: %s", uid, e)

    def voce(d):
        return {
            "tmdb_id":      d.get("tmdb_id"),
            "title":        d.get("title") or "",
            "content_type": d.get("content_type") or "movie",
            "poster_url":   d.get("poster_url") or "",
        }

    return {
        "visti":     [voce(d) for d in visti],
        "preferiti": [voce(d) for d in preferiti],
        "watchlist": [voce(d) for d in da_vedere],
    }


@app.post("/api/v1/raccolta", response_class=JSONResponse)
def api_raccolta_segna(
    request: Request,
    titolo: str = Body(..., embed=True),
    content_type: str = Body("movie", embed=True),
    visto: bool = Body(None, embed=True),
    preferito: bool = Body(None, embed=True),
    watchlist: bool = Body(None, embed=True),
    # ⚠️ Servono SOLO per la watchlist delle serie, che vive in
    # user_series_tracking ed e' indicizzata per tmdb_id (non per titolo come
    # tutto il resto di questo endpoint). La locandina si salva al momento
    # del track perche' la raccolta la rilegge da li' senza dover risolvere
    # di nuovo il titolo su TMDb.
    tmdb_id: int = Body(None, embed=True),
    poster_url: str = Body("", embed=True),
):
    """
    Segna o toglie visto e preferito.

    Un endpoint solo e non quattro: nell'app i due stati si toccano spesso
    insieme, e i campi lasciati a null restano invariati — cosi' si puo'
    cambiare solo "visto" senza sapere lo stato di "preferito".
    """
    utente = _richiedi_utente(request)
    titolo = (titolo or "").strip()
    if not titolo:
        raise HTTPException(status_code=400, detail="titolo mancante")
    if content_type not in ("movie", "tv"):
        raise HTTPException(status_code=400, detail="content_type deve essere movie o tv")
    if visto is None and preferito is None and watchlist is None:
        raise HTTPException(status_code=400, detail="niente da modificare")

    # ⚠️ upsert_title_state tratta None come "non toccare", ed e' cio' che
    # serve per i campi non inviati. Ma significa che per TOGLIERE un
    # preferito non si puo' passare None: si finirebbe per lasciarlo dov'e'.
    # Si passa la stringa vuota, che non e' None (quindi sovrascrive) e non e'
    # "liked" (quindi esce dal filtro di get_liked_states_by_user).
    preferenza = None
    if preferito is not None:
        preferenza = "liked" if preferito else ""

    # ── Serie: la watchlist non sta in user_title_state ───────────────
    #
    # ⚠️ Le serie hanno una riga sola per (utente, serie) con UNO stato fra
    # watchlist / watching / completed. Scrivere "watchlist" su una serie che
    # l'utente sta guardando ne cancellerebbe la stagione: e' una perdita di
    # dati silenziosa, e chi tocca il pulsante dall'app non puo' nemmeno
    # saperlo, perche' l'app quei due stati non li mostra.
    #
    # Quindi non si declassa: si risponde 409 con una frase leggibile, che
    # l'app mostra nella riga d'errore che ha gia'.
    if content_type == "tv":
        # Stessa regola del sito e dei film: segnare visto toglie dal
        # "da vedere". ⚠️ Vale anche qui, dove il "da vedere" sta in
        # un'altra tabella: senza questa riga una serie segnata vista
        # resterebbe in lista e l'app accenderebbe i due pulsanti insieme,
        # cioe' esattamente il difetto che si stava correggendo.
        wl_serie = watchlist
        if wl_serie is None and visto is True:
            wl_serie = False

        # ⚠️ Senza tmdb_id il tracking non si puo' nemmeno cercare. Se il
        # pulsante premuto era "da vedere" e' un errore del chiamante e va
        # detto; se era "visto", rifiutare tutto sarebbe peggio del
        # problema: si salva il visto e il tracking resta com'e'.
        if wl_serie is not None and not tmdb_id:
            if watchlist is not None:
                raise HTTPException(status_code=400,
                                    detail="per le serie serve tmdb_id")
            wl_serie = None

        if wl_serie is not None:
            try:
                riga = get_series_tracking(utente["id"], int(tmdb_id))
                stato_attuale = (dict(riga).get("status") if riga else None)

                if wl_serie:
                    if stato_attuale in ("watching", "completed"):
                        raise HTTPException(
                            status_code=409,
                            detail=("Questa serie e' gia' fra quelle che stai "
                                    "guardando: gestiscila da cosaguardo.com."))
                    set_series_tracking(
                        utente["id"], int(tmdb_id), titolo,
                        status="watchlist", poster_url=(poster_url or ""))
                elif stato_attuale == "watchlist":
                    # Si cancella solo se era davvero in watchlist: una serie
                    # "watching" o "completed" non si tocca da un pulsante
                    # che dice un'altra cosa, altrimenti si perde la stagione.
                    delete_series_tracking(utente["id"], int(tmdb_id))
            except HTTPException:
                raise
            except Exception as e:
                log.exception("api_raccolta_segna: tracking serie fallito: %s", e)
                raise HTTPException(status_code=500, detail="salvataggio non riuscito")

        # Gli altri due campi, se presenti, seguono la strada normale.
        if visto is None and preferito is None:
            stato = get_title_state(utente["id"], titolo, content_type)
            return {
                "titolo": titolo,
                "content_type": content_type,
                "visto": bool(stato["seen"]) if stato else False,
                "preferito": (stato["preference"] == "liked") if stato else False,
                "watchlist": _watchlist_attiva(utente["id"], titolo,
                                               content_type, tmdb_id, stato),
            }
        watchlist = None   # gia' gestita sopra: non deve finire in uts

    # ⚠️ Tutto dentro il try, rilettura compresa. Prima la rilettura stava
    # fuori: quando falliva (get_title_state non era importata, quindi
    # NameError) il salvataggio era gia' avvenuto ma la risposta era un 500,
    # e l'app tornava indietro su un dato che il server aveva invece scritto.
    try:
        # Stessa regola del sito: segnare visto toglie dalla watchlist.
        # ⚠️ Solo se il chiamante non ha detto esplicitamente il contrario
        # nella stessa richiesta: se l'app manda visto=true E watchlist=true
        # insieme, comanda cio' che ha scritto, non una regola implicita.
        wl = None if watchlist is None else (1 if watchlist else 0)
        if visto is True and watchlist is None:
            wl = 0

        upsert_title_state(
            utente["id"], titolo, content_type,
            seen=(None if visto is None else (1 if visto else 0)),
            preference=preferenza,
            watchlist=wl,
        )
        stato = get_title_state(utente["id"], titolo, content_type)
    except Exception as e:
        log.exception("api_raccolta_segna fallita: %s", e)
        raise HTTPException(status_code=500, detail="salvataggio non riuscito")

    return {
        "titolo": titolo,
        "content_type": content_type,
        "visto": bool(stato["seen"]) if stato else False,
        "preferito": (stato["preference"] == "liked") if stato else False,
        # ⚠️ Per le serie la verita' sta nel tracking, non in
        # user_title_state: la riga li' dentro non viene nemmeno scritta.
        "watchlist": _watchlist_attiva(utente["id"], titolo, content_type, tmdb_id,
                                       stato),
    }


def _watchlist_attiva(uid: int, titolo: str, content_type: str,
                      tmdb_id, stato) -> bool:
    """Se questo titolo e' nella lista "da vedere".

    Due sorgenti, perche' due meccanismi: i film stanno in
    user_title_state.watchlist, le serie in user_series_tracking con
    status='watchlist'. Chi chiama non deve sapere quale dei due.
    """
    if content_type == "tv":
        if not tmdb_id:
            return False
        try:
            riga = get_series_tracking(uid, int(tmdb_id))
            return bool(riga) and dict(riga).get("status") == "watchlist"
        except Exception:
            return False
    try:
        return bool(stato["watchlist"]) if stato else False
    except (IndexError, KeyError, TypeError):
        return False


@app.get("/api/v1/raccolta/stato", response_class=JSONResponse)
def api_raccolta_stato(
    request: Request,
    titolo: str = Query(...),
    content_type: str = Query("movie"),
    tmdb_id: int = Query(None),
):
    """
    Stato di un singolo titolo, per mostrare i pulsanti gia' accesi quando si
    apre una scheda. Senza, l'utente segnerebbe due volte lo stesso film.

    ⚠️ tmdb_id serve solo alle serie, la cui watchlist sta in un'altra
    tabella indicizzata per id. Senza, la scheda di una serie mostrerebbe
    "da vedere" sempre spento anche per una serie che e' in lista.
    """
    utente = _richiedi_utente(request)
    t = (titolo or "").strip()
    stato = get_title_state(utente["id"], t, content_type)
    return {
        "visto":     bool(stato["seen"]) if stato else False,
        "preferito": (stato["preference"] == "liked") if stato else False,
        "watchlist": _watchlist_attiva(utente["id"], t, content_type, tmdb_id, stato),
    }


@app.get("/api/v1/consigli-personali", response_class=JSONResponse)
def api_consigli_personali(request: Request):
    """
    I consigli su misura, gli stessi della dashboard del sito.

    ⚠️ NON si generano qui. Costruirli al volo richiede secondi, e in un'app
    quell'attesa e' insostenibile. Si restituisce cio' che e' gia' in cache e
    si dice se manca, cosi' l'app mostra un messaggio sensato invece di una
    rotella che gira a vuoto. La generazione parte in sottofondo, come sul
    sito dopo il login.
    """
    utente = _richiedi_utente(request)
    uid = utente["id"]

    # ⚠️ get_daily_recommendations vuole ANCHE la data: i consigli sono per
    # giorno. Chiamandola col solo user_id sollevava TypeError, che l'except
    # qui sotto trattava come "nessun consiglio" — e la sezione restava vuota
    # per sempre, in silenzio, mentre sul sito funzionava.
    oggi = datetime.now().strftime("%Y-%m-%d")

    try:
        pronti = get_daily_recommendations(uid, oggi) or []
    except Exception as e:
        log.warning("api_consigli_personali: lettura fallita uid=%s: %s", uid, e)
        pronti = []

    if not pronti:
        # Si avvia la generazione e si risponde subito: al prossimo giro
        # saranno pronti.
        try:
            _prefetch_daily_recs_async(uid)
        except Exception as e:
            log.debug("api_consigli_personali: prefetch fallito uid=%s: %s", uid, e)
        return {"risultati": [], "in_preparazione": True}

    # ⚠️ Le righe di daily_recommendations NON hanno la forma di un titolo
    # TMDb: contengono title, content_type, reason, score, poster_url — niente
    # tmdb_id. Passarle a _api_titolo_snello darebbe card senza id, cioè non
    # toccabili. Si costruisce la voce a mano e si risolve l'id con la stessa
    # funzione che usa /la-mia-raccolta.
    try:
        arricchiti = _enrich_titles_with_posters([dict(r) for r in pronti])
    except Exception as e:
        log.warning("api_consigli_personali: arricchimento fallito uid=%s: %s", uid, e)
        arricchiti = [dict(r) for r in pronti]

    return {
        "risultati": [
            {
                "tmdb_id":      d.get("tmdb_id"),
                "title":        d.get("title") or "",
                "content_type": d.get("content_type") or "movie",
                "poster_url":   d.get("poster_url") or "",
                "year":         None,
                "vote_average": None,
                # "reason" è la spiegazione del motore: è il pezzo che
                # distingue un consiglio da un elenco a caso, e l'app lo
                # mostra già nel campo "why".
                "why":          d.get("reason") or "",
            }
            for d in arricchiti
        ],
        "in_preparazione": False,
    }


@app.get("/api/v1/novita", response_class=JSONResponse)
def api_novita(request: Request, tipo: str = "film", limite: int = 10):
    """
    Gli ultimi usciti, una striscia per piattaforma.

    ⚠️ NON sono "le novità del catalogo": TMDb non sa quando un titolo è
    ARRIVATO su una piattaforma, solo quando è uscito. Qui ci sono i titoli
    usciti di recente che ora si trovano su quella piattaforma. È il limite
    della fonte, ed è il motivo per cui la sezione si chiama "Usciti di
    recente" — "Novità su Netflix" prometterebbe un'altra cosa.

    Una chiamata sola per l'app, sei verso TMDb dietro le quinte, con cache
    di 24 ore: le uscite non cambiano di ora in ora.
    """
    if tipo not in ("film", "serie"):
        raise HTTPException(status_code=400, detail="tipo deve essere film o serie")

    try:
        from core.recommendation_api import get_novita_tutte
        gruppi = get_novita_tutte(tipo=tipo, limit=max(1, min(limite, 20)))
    except Exception as e:
        log.exception("api_novita fallita: %s", e)
        return {"piattaforme": []}

    return {
        "piattaforme": [
            {
                "slug":      g["slug"],
                "etichetta": g["etichetta"],
                "titoli":    [_api_titolo_snello(t) for t in g["titoli"]],
            }
            for g in gruppi
        ]
    }


@app.get("/api/v1/trending", response_class=JSONResponse)
def api_trending(request: Request, limit: int = Query(12)):
    """
    I titoli DI TENDENZA OGGI, per la striscia in cima all'app.

    ⚠️ Questa riga diceva "i piu' visti del momento". Non e' quello che sono:
    la fonte e' `trending/all/day` di TMDb, cioe' popolarita' del giorno —
    ricerche e visite di scheda mescolate — e ne' TMDb ne' noi sappiamo cosa
    la gente abbia davvero guardato.
    ⚠️ E soprattutto non sono "i piu' apprezzati": quelli esistono per davvero
    e sono un'altra cosa (`get_top_rated_recent`: usciti negli ultimi 6 mesi,
    almeno 500 voti, media >= 7.0), ed e' cio' che il sito mostra in home sotto
    quel nome. L'app iOS aveva copiato quell'etichetta su QUESTI dati, e per
    mesi ha promesso una classifica di qualita' mostrando una di popolarita'.
    Corretto in 1.0.1. Una descrizione sbagliata non resta dov'e' scritta: da
    qui era arrivata fino allo schermo.

    Stessa fonte di /api/v1/daily — get_trending_cached, che ha la sua cache e
    non tocca il DB — ma restituisce la lista invece del singolo titolo del
    giorno. Nessun login richiesto: e' la prima cosa che vede chi apre l'app.
    """
    limit = max(1, min(limit, 20))
    titoli = get_trending_cached(limit=limit) or []

    # Solo quelli con locandina e id: senza immagine la striscia mostrerebbe
    # rettangoli vuoti, senza id il tocco non aprirebbe niente.
    validi = [t for t in titoli if t.get("poster_url") and t.get("tmdb_id")]

    return {
        "risultati": [
            {
                "tmdb_id":      t.get("tmdb_id"),
                "title":        t.get("title") or "",
                # Stessa forma dei titoli negli altri endpoint v1, cosi' l'app
                # riusa il modello Titolo invece di averne uno solo per questo.
                "year":         None,
                "poster_url":   t.get("poster_url") or "",
                "backdrop_url": "",
                "vote_average": t.get("vote_average"),
                "overview":     t.get("overview") or "",
                "content_type": t.get("content_type") or "movie",
                "genres":       [],
                "platforms":    [],
                "why":          t.get("label") or "",
            }
            for t in validi
        ],
    }


# La scelta del giorno, tenuta in memoria: {"data": "2026-10-13", "titolo": {...}}
_daily_scelto: dict = {}


@app.get("/api/v1/daily", response_class=JSONResponse)
def api_daily(request: Request):
    """
    Il titolo del giorno per il widget iOS.

    ⚠️ Non usa /home-picks: quello richiede il login e risponde 401 senza.
    Il widget gira anche prima che l'utente abbia un account — anzi, e' la
    prima cosa che vede chi installa l'app — quindi la fonte deve funzionare
    per chiunque. get_trending_cached ha gia' la sua cache e non tocca il DB.

    LO STESSO PER TUTTI, LO STESSO PER TUTTO IL GIORNO. La scelta e' derivata
    dalla data, non casuale: se cambiasse a ogni aggiornamento del widget
    l'utente vedrebbe il titolo saltare piu' volte al giorno senza motivo, e
    non potrebbe tornare a cercare quello che aveva visto la mattina.
    """
    titoli = get_trending_cached(limit=20) or []
    # Solo quelli con locandina e id: un widget senza immagine non ha senso,
    # e senza id non si potrebbe aprire la scheda al tocco.
    validi = [t for t in titoli if t.get("poster_url") and t.get("tmdb_id")]
    if not validi:
        raise HTTPException(status_code=503, detail="nessun titolo disponibile")

    oggi = datetime.now().strftime("%Y-%m-%d")

    # ⚠️ NON si indicizza piu' con validi[giorno % len(validi)]. Quell'indice
    # dipende dalla LUNGHEZZA della lista, e i trending si aggiornano ogni 10
    # minuti: bastava che TMDb aggiungesse o togliesse un titolo perche' il
    # widget cambiasse film a meta' giornata, senza che fosse cambiato il
    # giorno. Chi aveva visto un titolo la mattina non riusciva piu' a
    # ritrovarlo.
    #
    # Ora la scelta deriva dall'IDENTITA' del titolo: per ogni candidato si
    # calcola un'impronta da data + tmdb_id e vince la piu' bassa. Finche' quel
    # titolo resta fra i trending, resta il titolo del giorno, qualunque cosa
    # entri o esca dalla lista.
    import hashlib as _hl

    def _impronta(t):
        return _hl.md5(f"{oggi}:{t.get('tmdb_id')}".encode()).hexdigest()

    scelto = min(validi, key=_impronta)

    # Memoria della scelta, per la giornata in corso: rende il titolo stabile
    # anche nel caso in cui il vincitore esca del tutto dai trending.
    global _daily_scelto
    if _daily_scelto.get("data") == oggi and _daily_scelto.get("titolo"):
        precedente = _daily_scelto["titolo"]
        # Si riusa solo se quel titolo e' ancora disponibile: un widget che
        # rimanda a una scheda sparita sarebbe peggio di un cambio.
        if any(t.get("tmdb_id") == precedente.get("tmdb_id") for t in validi):
            scelto = precedente
    _daily_scelto = {"data": oggi, "titolo": scelto}

    return {
        "tmdb_id":      scelto.get("tmdb_id"),
        "title":        scelto.get("title") or "",
        "content_type": scelto.get("content_type") or "movie",
        "poster_url":   scelto.get("poster_url") or "",
        "overview":     scelto.get("overview") or "",
        "label":        scelto.get("label") or "",
        # Data di validita': il widget la usa per sapere quando il contenuto
        # e' da considerarsi vecchio, senza doverlo dedurre.
        "data":         oggi,
    }


# ── Opzioni dei filtri, servite dal server ─────────────────────────────────
# ⚠️ Le etichette NON stanno scritte in Swift. Se un domani aggiungi un mood o
# ne rinomini uno — come e' gia' successo con "Da innamorarsi" e "Da brividi" —
# l'app si adegua da sola alla prossima apertura, senza dover pubblicare una
# versione nuova sull'App Store e aspettare che tutti aggiornino.
#
# Le CHIAVI devono restare quelle che get_scopri_results si aspetta: sono le
# stesse dei link del sito, e cambiarle romperebbe entrambi.
_FILTRI_GENERI = [
    ("azione", "Azione"), ("thriller", "Thriller"), ("horror", "Horror"),
    ("commedia", "Commedia"), ("dramma", "Dramma"), ("fantascienza", "Fantascienza"),
    ("romantico", "Romantico"), ("animazione", "Animazione"), ("crimine", "Crimine"),
    ("documentario", "Documentario"), ("mistero", "Mistero"), ("western", "Western"),
]

# Etichette allineate a scopri.html: nessuna parola in comune con la riga
# Genere, altrimenti "Romantico" comparirebbe due volte e "Spaventoso" sarebbe
# l'Horror con un altro nome.
_FILTRI_MOOD = [
    ("leggero", "Leggero", "\U0001F604"),
    ("intenso", "Intenso", "\U0001F624"),
    ("romantico", "Da innamorarsi", "\u2764\uFE0F"),
    ("adrenalinico", "Adrenalinico", "\u26A1"),
    ("riflessivo", "Riflessivo", "\U0001F914"),
    ("spaventoso", "Da brividi", "\U0001F47B"),
]

_FILTRI_PIATTAFORME = [
    ("netflix", "Netflix"), ("prime", "Prime Video"), ("disney", "Disney+"),
    ("apple", "Apple TV+"), ("paramount", "Paramount+"), ("now", "NOW"),
]

# ⚠️ I VALORI devono essere esattamente quelli che get_scopri_results
# confronta: "recenti", "anno", "classici". Valori inventati (6m, 1y...) non
# corrispondono a nessun ramo e il filtro viene ignorato IN SILENZIO — nessun
# errore, solo risultati non filtrati. E' successo davvero.
_FILTRI_PERIODI = [
    ("recenti",  "Ultimi 6 mesi"),
    ("anno",     "Ultimo anno"),
    ("classici", "Classici"),
]

# Punto e non virgola nei valori: la virgola sta solo nell'etichetta mostrata.
_FILTRI_VOTI = [
    ("7", "7+ Buoni"), ("7.5", "7,5+ Ottimi"), ("8", "8+ Eccellenti"),
]


@app.get("/api/v1/filtri", response_class=JSONResponse)
def api_filtri(request: Request):
    """Opzioni disponibili per la schermata Scopri dell'app."""
    return {
        "tipi": [
            {"valore": "film",  "etichetta": "Film"},
            {"valore": "serie", "etichetta": "Serie TV"},
        ],
        "generi":      [{"valore": v, "etichetta": e} for v, e in _FILTRI_GENERI],
        "mood":        [{"valore": v, "etichetta": e, "emoji": m} for v, e, m in _FILTRI_MOOD],
        "piattaforme": [{"valore": v, "etichetta": e} for v, e in _FILTRI_PIATTAFORME],
        "periodi":     [{"valore": v, "etichetta": e} for v, e in _FILTRI_PERIODI],
        "voti":        [{"valore": v, "etichetta": e} for v, e in _FILTRI_VOTI],
        # L'app deve sapere che i due si escludono, senza doverlo indovinare:
        # agiscono sullo stesso parametro TMDb (with_genres) e insieme
        # produrrebbero combinazioni impossibili, tipo Horror + Da innamorarsi.
        "genere_e_mood_esclusivi": True,
    }


@app.get("/api/v1/scopri", response_class=JSONResponse)
def api_scopri(
    request: Request,
    tipo: str = Query("film"),
    genere: str = Query(""),
    mood: str = Query(""),
    piattaforma: str = Query(""),
    anno: str = Query(""),
    voto: str = Query(""),
    page: int = Query(1),
):
    """
    Griglia filtrata, equivalente v1 di /scopri/json.

    ⚠️ Non si fa chiamare all'app direttamente /scopri/json: quello e' un
    endpoint del SITO, non segue il contratto v1, e la sua forma cambia quando
    si tocca la paginazione o i filtri del web. Un'app gia' pubblicata si
    romperebbe in mano agli utenti. Qui la risposta ha una forma stabile e i
    titoli sono nella stessa struttura degli altri endpoint v1.
    """
    # Stessa regola del sito: mood e genere si escludono, il mood vince.
    if mood:
        genere = ""

    try:
        dati = get_scopri_results(
            tipo=tipo, genere=genere, mood=mood,
            piattaforma=piattaforma, anno=anno, voto=voto, page=page
        )
    except Exception as e:
        log.exception("api_scopri fallita: %s", e)
        raise HTTPException(status_code=500, detail="ricerca non disponibile")

    risultati = dati.get("results", []) or []
    totale = dati.get("total", 0) or 0

    return {
        "risultati": [_api_titolo_snello(r) for r in risultati],
        "pagina": page,
        "totale": totale,
        # Calcolato qui e non lasciato all'app: la regola (20 per pagina, e il
        # totale gia' diviso per le pagine TMDb consumate quando e' attivo il
        # filtro voto) sta nel motore, ed e' li' che deve restare.
        "altre_pagine": (page * 20) < totale,
    }


def _api_piattaforme(providers) -> list:
    """
    Appiattisce i provider della scheda in una lista per l'app.

    ⚠️ get_detail_* restituisce un DIZIONARIO con dentro flatrate / rent / buy
    e un "link" generico, non una lista: passarlo cosi' com'e' all'app
    significava consegnarle una struttura che non sapeva leggere. Qui diventa
    una lista piatta con il tipo di accesso esplicito.

    Ogni voce porta gia' il link affiliato quando c'e' (is_affiliate=True) e
    quello JustWatch altrimenti: la logica sta nel motore, dove serve anche al
    sito, e non va duplicata.
    """
    if not isinstance(providers, dict):
        # Se un giorno il motore restituisse gia' una lista, la si passa.
        return providers if isinstance(providers, list) else []

    fuori = []
    visti = set()
    # L'ordine conta: l'abbonamento prima del noleggio e dell'acquisto, perche'
    # e' quello che interessa a chi cerca "dove lo vedo".
    for chiave, accesso in (("flatrate", "abbonamento"),
                            ("rent", "noleggio"),
                            ("buy", "acquisto")):
        for p in providers.get(chiave) or []:
            if not isinstance(p, dict):
                continue
            nome = (p.get("name") or "").strip()
            if not nome:
                continue
            # Una piattaforma che offre lo stesso titolo in abbonamento e a
            # noleggio comparirebbe due volte: si tiene la prima, cioe' la
            # forma di accesso migliore per l'utente.
            chiave_nome = nome.lower()
            if chiave_nome in visti:
                continue
            visti.add(chiave_nome)

            fuori.append({
                "nome":      nome,
                "accesso":   accesso,
                "logo_url":  p.get("logo_url") or "",
                "colore":    p.get("color") or "",
                "link":      p.get("link") or "",
                # L'app deve sapere quali link sono affiliati: serve a mostrare
                # l'informativa, che e' un obbligo del programma Amazon e una
                # richiesta esplicita delle linee guida App Store.
                "affiliato": bool(p.get("is_affiliate")),
            })
    return fuori


@app.get("/api/v1/detail/{content_type}/{tmdb_id}/simili", response_class=JSONResponse)
def api_detail_simili(request: Request, content_type: str, tmdb_id: int):
    """
    I titoli simili, a parte dalla scheda.

    E' la chiamata lenta: al primo accesso a un titolo fa girare il motore dei
    consigli. Separandola, la scheda compare subito e questa sezione si
    riempie dopo — che e' anche l'ordine in cui l'utente le guarda.
    """
    if content_type not in ("movie", "tv"):
        raise HTTPException(status_code=400, detail="content_type deve essere movie o tv")

    detail = get_detail_movie(tmdb_id) if content_type == "movie" else get_detail_tv(tmdb_id)
    if not detail or not detail.get("title"):
        return {"similar": []}

    try:
        simili = (_cached_similar_movies(tmdb_id, detail["title"])
                  if content_type == "movie"
                  else _cached_similar_tv(tmdb_id, detail["title"]))
    except Exception as e:
        log.warning("api_detail_simili fallita su %s: %s", tmdb_id, e)
        simili = []

    return {"similar": [_api_titolo_snello(s) for s in simili]}


@app.get("/api/v1/detail/{content_type}/{tmdb_id}", response_class=JSONResponse)
def api_detail(request: Request, content_type: str, tmdb_id: int,
               con_simili: int = 0):
    """
    La scheda di un titolo.

    ⚠️ I TITOLI SIMILI NON SI CALCOLANO QUI. _cached_similar_* e' in cache, ma
    al primo accesso a un film lancia il motore dei consigli — 4-5 secondi —
    piu' sei chiamate TMDb: tutta la scheda restava in attesa di una sezione
    che sta in fondo e che l'utente vede solo scorrendo.
    Ora la scheda torna subito e l'app chiede i simili a parte, con
    /api/v1/detail/{tipo}/{id}/simili.

    con_simili=1 li include comunque, per chi preferisce una chiamata sola.
    """
    if content_type not in ("movie", "tv"):
        raise HTTPException(status_code=400, detail="content_type deve essere movie o tv")

    detail = get_detail_movie(tmdb_id) if content_type == "movie" else get_detail_tv(tmdb_id)
    if not detail:
        raise HTTPException(status_code=404, detail="titolo non trovato")

    # Stesso filtro adulti delle pagine HTML: l'API non deve essere una
    # scorciatoia per raggiungere cio' che il sito blocca.
    try:
        from core.recommendation_api import _is_adult_content
        if _is_adult_content(detail):
            raise HTTPException(status_code=404, detail="titolo non trovato")
    except HTTPException:
        raise
    except Exception as e:
        log.warning("api_detail: controllo adulti fallito su %s: %s", tmdb_id, e)

    simili = []
    if con_simili:
        try:
            if detail.get("title"):
                simili = (_cached_similar_movies(tmdb_id, detail["title"])
                          if content_type == "movie"
                          else _cached_similar_tv(tmdb_id, detail["title"]))
        except Exception as e:
            log.warning("api_detail: simili falliti su %s: %s", tmdb_id, e)

    return {
        "tmdb_id":        tmdb_id,
        "content_type":   content_type,
        "title":          detail.get("title") or "",
        "original_title": detail.get("original_title") or "",
        "tagline":        detail.get("tagline") or "",
        "overview":       detail.get("overview") or "",
        "poster_url":     detail.get("poster_url") or "",
        "backdrop_url":   detail.get("backdrop_url") or "",
        "release_date":   detail.get("release_date") or detail.get("first_air_date") or "",
        "runtime":        detail.get("runtime"),
        "vote_average":   detail.get("vote_average"),
        "vote_count":     detail.get("vote_count"),
        "genres":         detail.get("genres") or [],
        "director":       detail.get("director") or "",
        "cast":           detail.get("cast") or [],
        "trailer_key":    detail.get("trailer_key") or "",
        "piattaforme":    _api_piattaforme(detail.get("providers")),
        # Manteniamo anche la chiave vecchia: un'app gia' pubblicata che
        # leggesse "providers" non deve rompersi. Regola della v1.
        "providers":      detail.get("providers") or [],
        "similar":        [_api_titolo_snello(s) for s in simili],
        # L'app non ha login: il link porta al sito, con l'origine tracciata.
        "web_url":        f"https://cosaguardo.com/{'serie' if content_type == 'tv' else 'film'}/{tmdb_id}?src=ios",
    }


@app.get("/film/{tmdb_id}", response_class=HTMLResponse)
def film_detail(request: Request, tmdb_id: int):
    detail = get_detail_movie(tmdb_id)
    if not detail:
        return RedirectResponse(url="/", status_code=302)

    # Blocco contenuti per adulti: 404 se TMDb segna il film come adult o
    # se passa il filtro keyword (es. "After Porn Ends 2", produzioni Brazzers).
    try:
        from core.recommendation_api import _is_adult_content
        if _is_adult_content(detail):
            raise HTTPException(status_code=404, detail="Pagina non trovata")
    except HTTPException:
        raise
    except Exception as e:
        # _is_adult_content non disponibile o crasha: meglio mostrare il film
        # (fail-open per non rompere la navigazione su contenuti legittimi).
        log.warning("film_detail: adult-content check fallito su tmdb_id=%s: %s", tmdb_id, e)

    user_id = request.session.get("user_id")
    title_state = {}
    if user_id and detail.get("title"):
        title_state = get_title_states_map(user_id, "movie").get(
            detail["title"].strip().lower(), {}
        )

    # Sezione "film simili" — pezzo costoso (motore consigli), in cache per
    # tmdb_id (vedi _cached_similar_movies). I bot la saltano.
    similar = []
    if detail.get("title") and not _is_bot(request):
        similar = _cached_similar_movies(tmdb_id, detail["title"])

    # ── Indicizzazione (PR-3, 01/06/2026) ─────────────────────────────────
    # Strategia: /film/{id} è una pagina ricca per UX ma duplica
    # /dove-vedere/{slug} quando il titolo è nei nostri SEO curati. Per non
    # creare cannibalizzazione tra ~1.400 pagine curate e ~50K pagine
    # /film/{id} generiche (che Google stava indicizzando in massa):
    #   - SE il titolo è in seo_titles → INDEX + canonical → /dove-vedere/{slug}
    #     (autorità concentrata sull'URL curato, UX preservata per gli utenti)
    #   - SE NON è in seo_titles → NOINDEX, follow (la maggioranza dei TMDb id)
    seo_slug = get_slug_by_tmdb_id(tmdb_id, "movie")
    if seo_slug:
        meta_robots = "index, follow"
        canonical_url = f"https://cosaguardo.com/dove-vedere/{seo_slug}"
    else:
        meta_robots = "noindex, follow"
        canonical_url = None

    return templates.TemplateResponse(
        request=request,
        name="detail.html",
        context={
            "request":    request,
            "detail":     detail,
            "similar":    similar,
            "is_logged_in": bool(user_id),
            "is_liked":   title_state.get("preference") == "liked",
            "is_seen":    title_state.get("seen", 0) == 1,
            "is_watchlist": title_state.get("watchlist", 0) == 1,
            "seo_slug":   seo_slug,
            # Link prova gratuita Prime (bounty 3 €) per la CTA nelle schede
            "amazon_bounty_link": get_amazon_bounty_link("film"),
            "meta_robots":  meta_robots,
            "canonical_url": canonical_url,
            # Per chip generi cliccabili → /scopri (vedi GENRE_TO_SCOPRI_SLUG)
            "scopri_tipo":      "film",
            "genre_to_slug":    genre_to_scopri_slug,
        },
    )


@app.get("/serie/{tmdb_id}", response_class=HTMLResponse)
def serie_detail(request: Request, tmdb_id: int):
    detail = get_detail_tv(tmdb_id)
    if not detail:
        return RedirectResponse(url="/", status_code=302)

    # Blocco contenuti per adulti
    try:
        from core.recommendation_api import _is_adult_content
        if _is_adult_content(detail):
            raise HTTPException(status_code=404, detail="Pagina non trovata")
    except HTTPException:
        raise
    except Exception as e:
        # Stesso fail-open di film_detail.
        log.warning("serie_detail: adult-content check fallito su tmdb_id=%s: %s", tmdb_id, e)

    # Serie senza alcun contenuto da mostrare: niente poster, niente trama
    # italiana e quasi nessun voto. Sono i daily soap stranieri che TMDb
    # registra con migliaia di episodi vuoti: la scheda renderizzava un
    # elenco infinito di puntate senza nulla dentro. Meglio un 404.
    try:
        _no_poster   = not (detail.get("poster_url") or "").strip()
        _no_overview = not (detail.get("overview") or "").strip()
        _no_votes    = int(detail.get("vote_count") or 0) < 20
        if _no_poster and _no_overview and _no_votes:
            raise HTTPException(status_code=404, detail="Pagina non trovata")
    except HTTPException:
        raise
    except Exception as e:
        # Fail-open come per il check adult: meglio mostrare la scheda.
        log.warning("serie_detail: check contenuto vuoto fallito su tmdb_id=%s: %s", tmdb_id, e)

    user_id = request.session.get("user_id")
    title_state = {}
    if user_id and detail.get("title"):
        title_state = get_title_states_map(user_id, "tv").get(
            detail["title"].strip().lower(), {}
        )

    # Sezione "serie simili" — pezzo costoso (motore consigli TV), in cache
    # per tmdb_id (vedi _cached_similar_tv). I bot la saltano.
    similar = []
    if detail.get("title") and not _is_bot(request):
        similar = _cached_similar_tv(tmdb_id, detail["title"])

    # Tracking utente (sto guardando / voglio guardare / completata).
    # None se non loggato o se non ha mai tracciato questa serie.
    series_tracking = None
    if user_id:
        try:
            series_tracking = get_series_tracking(user_id, tmdb_id)
        except Exception as e:
            log.warning("serie_detail: get_series_tracking uid=%s tmdb_id=%s: %s",
                        user_id, tmdb_id, e)

    # Indicizzazione (PR-3): vedi commento in film_detail per dettagli completi.
    seo_slug = get_slug_by_tmdb_id(tmdb_id, "tv")
    if seo_slug:
        meta_robots = "index, follow"
        canonical_url = f"https://cosaguardo.com/dove-vedere/{seo_slug}"
    else:
        meta_robots = "noindex, follow"
        canonical_url = None

    return templates.TemplateResponse(
        request=request,
        name="detail.html",
        context={
            "request":    request,
            "detail":     detail,
            "similar":    similar,
            "is_logged_in": bool(user_id),
            "is_liked":   title_state.get("preference") == "liked",
            "is_seen":    title_state.get("seen", 0) == 1,
            "seo_slug":   seo_slug,
            # Link prova gratuita Prime (bounty 3 €) per la CTA nelle schede
            "amazon_bounty_link": get_amazon_bounty_link("serie"),
            "meta_robots":   meta_robots,
            "canonical_url": canonical_url,
            "series_tracking": series_tracking,
            # Per chip generi cliccabili → /scopri (vedi GENRE_TO_SCOPRI_SLUG)
            "scopri_tipo":      "serie",
            "genre_to_slug":    genre_to_scopri_slug,
        },
    )


@app.get("/news", response_class=JSONResponse)
def news_endpoint():
    """Feed RSS news cinema aggregato — cached 1h."""
    return get_news_cached(limit=8)


@app.get("/profilo", response_class=HTMLResponse)
def profilo(request: Request):
    # Onboarding pendente (account Google senza consensi): niente area
    # utente finche' non passa da /completa-profilo.
    _r = _redirect_se_onboarding_pendente(request)
    if _r:
        return _r
    user_id = request.session.get("user_id")
    if not user_id:
        return RedirectResponse(url="/login", status_code=303)

    user = get_user_by_id(user_id)
    if not user:
        request.session.clear()
        return RedirectResponse(url="/login", status_code=303)

    stats      = get_user_stats(user_id)
    searches   = get_searches_by_user(user_id, limit=10)
    liked_titles = [dict(row) for row in get_liked_states_by_user(user_id)]
    taste_profile = build_taste_profile(searches)

    # build_dashboard_recommendations potrebbe usare poster_url/tmdb_id su
    # liked_titles, quindi facciamo un lookup BATCH dalla cache (veloce,
    # SQL in-memory). MA niente più TMDb fallback: era il pezzo lento del
    # vecchio profilo. Items senza poster in cache restano senza, costa zero.
    seen_titles = stats.get("seen", [])
    all_items   = liked_titles + seen_titles
    if all_items:
        try:
            keys = [(item["title"], item["content_type"]) for item in all_items]
            cached_map = get_poster_cache(keys)
            for item in all_items:
                key = (item["title"], item["content_type"])
                cached = cached_map.get(key)
                if cached:
                    item["poster_url"] = cached.get("poster_url", "")
                    item["tmdb_id"]    = cached.get("tmdb_id")
                else:
                    item.setdefault("poster_url", "")
                    item.setdefault("tmdb_id", None)
        except Exception as e:
            log.warning("profilo: poster_cache lookup fallita uid=%s: %s", user_id, e)

    # Consigli del giorno (stessa logica del vecchio dashboard)
    today_key  = datetime.now().strftime("%Y-%m-%d")
    daily_recs = get_daily_recommendations(user_id, today_key)

    if not daily_recs:
        # Prima visita del giorno: c'è probabilmente già un prefetch in corso
        # avviato da /home o /login. Aspettiamo che finisca invece di lanciare
        # un calcolo parallelo (sarebbe spreco di TMDb + DB writes).
        # Se non era in corso, avviamolo noi e poi aspettiamo.
        _prefetch_daily_recs_async(user_id)
        _wait_for_daily_recs(user_id, timeout=90)
        daily_recs = get_daily_recommendations(user_id, today_key)

    if daily_recs and len(daily_recs) > 0:
        recommendations = [dict(rec) for rec in daily_recs]
    else:
        # Caso degenere: prefetch fallito o timeout > 90s. Fallback sincrono
        # come ultima risorsa — meglio una pagina con consigli che senza.
        log.warning("profilo: daily_recs ancora vuoto dopo wait uid=%s, fallback sync", user_id)
        recommendations = build_dashboard_recommendations(
            user_id=user_id,
            searches=searches,
            liked_titles=liked_titles,
            taste_profile=taste_profile,
        )
        if recommendations:
            save_daily_recommendations(user_id, today_key, recommendations)

    return templates.TemplateResponse(
        request=request,
        name="profilo.html",
        context={
            "request":         request,
            "user_email":      user["email"],
            "user_name":       f"{user['first_name'] or ''} {user['last_name'] or ''}".strip() or user["email"],
            "stats":           stats,
            "taste_profile":   taste_profile,
            "recommendations": recommendations,
            "searches":        searches,
        },
    )


@app.get("/tmdb-id", response_class=JSONResponse)
def get_tmdb_id(title: str = "", content_type: str = "movie"):
    """
    Restituisce il tmdb_id per un titolo — usato dal modal del profilo
    per costruire il link /film/{id} o /serie/{id}.
    """
    title = title.strip()
    if not title:
        return {"tmdb_id": None}

    if content_type == "tv":
        try:
            result = find_tv_by_title(title)
            tmdb_id = result.get("id") or result.get("tv_id") if result else None
        except Exception as e:
            log.debug("get_tmdb_id: find_tv_by_title('%s') fallita: %s", title, e)
            tmdb_id = None
    else:
        try:
            info = get_movie_tmdb_info(title)
            tmdb_id = info.get("tmdb_id") if info else None
        except Exception as e:
            log.debug("get_tmdb_id: get_movie_tmdb_info('%s') fallita: %s", title, e)
            tmdb_id = None

    return {"tmdb_id": tmdb_id}

# ─── Google OAuth ─────────────────────────────────────────────────────────
import httpx
import secrets
import logging

logger = logging.getLogger("cosaguardo.oauth")

GOOGLE_CLIENT_ID     = os.environ.get("GOOGLE_CLIENT_ID", "")
GOOGLE_CLIENT_SECRET = os.environ.get("GOOGLE_CLIENT_SECRET", "")
GOOGLE_REDIRECT_URI  = os.environ.get("GOOGLE_REDIRECT_URI", "https://cosaguardo.com/auth/google/callback")


@app.get("/auth/google")
def google_login(request: Request, app_nativa: int = 0):
    """Redirect a Google per il login OAuth.
    Genera uno state CSRF token e lo salva in sessione per verifica al callback.

    app_nativa=1: la richiesta arriva dall'app iOS. Al termine il callback
    restituira' un token invece di creare una sessione web, e reindirizzera'
    su cosaguardo:// invece che su /profilo.
    """
    import urllib.parse

    # CSRF protection — genera state token e salva in sessione
    state = secrets.token_urlsafe(32)

    # ⚠️ La provenienza viaggia DENTRO lo state, non nel cookie di sessione.
    # ASWebAuthenticationSession isola i cookie del browser che apre, quindi
    # la sessione del sito puo' non sopravvivere al giro su Google: il ramo
    # app_nativa non scattava e l'utente restava collegato nel pannello ma
    # non nell'app.
    #
    # Lo state resta imprevedibile e verificabile: il prefisso "app-" non
    # indebolisce la protezione CSRF, perche' il confronto avviene comunque
    # sull'intera stringa salvata in sessione quando c'e'.
    if app_nativa:
        state = "app-" + state

    request.session["oauth_state"] = state

    params = {
        "client_id":     GOOGLE_CLIENT_ID,
        "redirect_uri":  GOOGLE_REDIRECT_URI,
        "response_type": "code",
        "scope":         "openid email profile",
        "access_type":   "online",
        "prompt":        "select_account",
        "state":         state,
    }
    url = "https://accounts.google.com/o/oauth2/v2/auth?" + urllib.parse.urlencode(params)
    return RedirectResponse(url=url)


def _uscita_oauth_errore(request: Request, motivo: str):
    """
    Dove mandare l'utente quando l'accesso Google fallisce.

    ⚠️ Un solo punto per tutte le uscite in errore: dall'app un redirect su
    /login lascerebbe l'utente dentro la finestra Safari senza modo di
    tornare indietro, e con cinque punti di uscita era facile dimenticarne
    uno.
    """
    # Lo state arriva come parametro del callback: si legge da li' e non
    # dalla sessione, per lo stesso motivo spiegato in google_login.
    stato = request.query_params.get("state", "")
    if stato.startswith("app-"):
        return RedirectResponse(url=f"cosaguardo://accesso?errore={motivo}",
                                status_code=302)
    return RedirectResponse(url=f"/login?error=google_{motivo}", status_code=302)


@app.get("/auth/google/callback")
def google_callback(request: Request, code: str = "", state: str = "", error: str = ""):
    """Callback Google OAuth — crea o logga l'utente."""
    if error or not code:
        return _uscita_oauth_errore(request, "cancelled")

    # CSRF check — verifica state e consuma il token (one-shot)
    expected_state = request.session.pop("oauth_state", None)
    if not expected_state or not state or not secrets.compare_digest(state, expected_state):
        logger.warning("OAuth state mismatch o assente — possibile CSRF attempt")
        return _uscita_oauth_errore(request, "state")

    try:
        # 1. Scambia il code con il token
        token_resp = httpx.post(
            "https://oauth2.googleapis.com/token",
            data={
                "code":          code,
                "client_id":     GOOGLE_CLIENT_ID,
                "client_secret": GOOGLE_CLIENT_SECRET,
                "redirect_uri":  GOOGLE_REDIRECT_URI,
                "grant_type":    "authorization_code",
            },
            timeout=10,
        )
        token_data = token_resp.json()
        access_token = token_data.get("access_token")

        if not access_token:
            logger.warning("OAuth token exchange failed: %s", token_data.get("error", "unknown"))
            return _uscita_oauth_errore(request, "failed")

        # 2. Recupera info utente da Google
        userinfo_resp = httpx.get(
            "https://www.googleapis.com/oauth2/v2/userinfo",
            headers={"Authorization": f"Bearer {access_token}"},
            timeout=10,
        )
        userinfo = userinfo_resp.json()
        email = userinfo.get("email", "").strip().lower()
        email_verified = userinfo.get("verified_email", False)

        if not email:
            return _uscita_oauth_errore(request, "no_email")

        # Account takeover protection: rifiuta email non verificate da Google.
        # Senza questo check, chiunque potrebbe rivendicare un account altrui
        # registrando una Google identity non-verificata con la stessa email.
        if not email_verified:
            logger.warning("OAuth: email %s rifiutata, non verificata da Google", email)
            return _uscita_oauth_errore(request, "unverified")

        # 3. Crea o recupera l'utente
        user = get_user_by_email(email)
        if not user:
            # Nuovo utente — password casuale, non usata per il login Google.
            # onboarding_done=False: questo percorso NON raccoglie i consensi
            # (privacy, termini, 16 anni) ne' la data di nascita, che il modulo
            # /register invece impone. L'utente viene fermato su
            # /completa-profilo finche' non li fornisce.
            # Nome e cognome arrivano da Google: si salvano subito, cosi' nella
            # pagina di completamento l'utente li conferma invece di digitarli.
            user_id = create_user(
                email, secrets.token_hex(32),
                first_name=(userinfo.get("given_name") or "").strip(),
                last_name=(userinfo.get("family_name") or "").strip(),
                onboarding_done=False,
                # ⚠️ CORRETTO IL 13/11/2026. Prima qui c'era solo la lettura
                # della sessione, col commento "la sessione sopravvive al giro
                # su Google e torna qui". Vale per il web, NON per l'app: l'app
                # usa ASWebAuthenticationSession, che isola i cookie, e infatti
                # la provenienza viaggia nello `state` col prefisso "app-"
                # proprio perche' la sessione puo' non sopravvivere.
                #
                # Risultato: chi si registrava dall'app iOS con Google veniva
                # contato come "sito". Il difetto falsava esattamente il
                # confronto fra iOS e Android che serve per decidere dove
                # spendere in pubblicita'.
                #
                # L'informazione era gia' qui: tre righe sotto il codice fa
                # `crea_api_token(user_id, "iOS")` sullo stesso `state`.
                # Il METODO (Google) e' un'altra cosa e si legge altrove; qui
                # interessa DA DOVE e' arrivata la persona.
                signup_source=(
                    "ios-google" if (state or "").startswith("app-")
                    else (request.session.get("cg_signup_source", "") or "sito")
                ),
            )
        else:
            user_id = user["id"]

        # 4a. Richiesta dall'app nativa: si restituisce un token e si
        #     reindirizza sullo schema dell'app. NON si crea la sessione web:
        #     il browser usato dall'app viene chiuso subito dopo, e lasciare
        #     un cookie di sessione non servirebbe a nessuno.
        if (state or "").startswith("app-"):
            import urllib.parse as _up
            token = crea_api_token(user_id, "iOS")
            # Il token viaggia nell'URL perche' e' l'unico modo di passarlo
            # ad ASWebAuthenticationSession, ma e' usa-e-getta: vale solo per
            # quel dispositivo e si revoca uscendo.
            return RedirectResponse(
                url=f"cosaguardo://accesso?token={_up.quote(token)}",
                status_code=302
            )

        # 4b. Percorso web normale.
        request.session["user_id"]    = user_id
        request.session["user_email"] = email

        if needs_onboarding(user_id):
            return RedirectResponse(url="/completa-profilo", status_code=302)
        return RedirectResponse(url="/profilo", status_code=302)

    except Exception as e:
        logger.exception("OAuth callback error: %s", e)
        return _uscita_oauth_errore(request, "error")
# ──────────────────────────────────────────────────────────────────────────

# ─── Sezione sport: la mappa dei diritti TV ───────────────────────────────
#
# I dati stanno in sport/diritti-italia.yaml, scritti e verificati a mano.
# Nessuna API: i fornitori che danno i broadcaster italiani costano 35 €/mese
# e nessuno dichiara di coprire l'Italia (handover 48).
#
# ⚠️ PyYAML NON ERA fra le dipendenze. E' stato aggiunto a requirements.txt,
# ma l'import resta protetto di proposito: se l'installazione fallisse deve
# spegnersi la sezione sport, non l'intero sito. Il guasto resta visibile —
# le rotte rispondono 404 e il log dice perche' — quindi non e' silenzioso.
try:
    import yaml as _yaml
except Exception as _e_yaml:
    _yaml = None
    log.error("sport: PyYAML non disponibile, sezione disattivata: %s", _e_yaml)

_SPORT_PERCORSO = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                               "sport", "diritti-italia.yaml")
_sport_cache = None


def _sport_competizioni() -> list:
    """Le competizioni, caricate una volta sola e tenute in memoria.

    ⚠️ Il campo `nota` viene TOLTO qui, all'ingresso. Contiene appunti interni
    — dubbi, cose da riverificare, valutazioni commerciali — e in una prima
    versione del template finiva renderizzato in pagina. Rimuoverlo alla fonte
    e' piu' sicuro che ricordarsi di non stamparlo in ogni template futuro.
    """
    global _sport_cache
    if _sport_cache is not None:
        return _sport_cache
    if _yaml is None:
        _sport_cache = []
        return _sport_cache

    try:
        from core.recommendation_api import (_build_affiliate_link,
                                             _link_diretto_piattaforma)
    except (ImportError, AttributeError) as e:
        log.warning("sport: link affiliati non disponibili: %s", e)
        _build_affiliate_link = _link_diretto_piattaforma = None

    try:
        with open(_SPORT_PERCORSO, encoding="utf-8") as f:
            dati = _yaml.safe_load(f) or {}
        voci = dati.get("competizioni") or []
        for c in voci:
            c.pop("nota", None)
            slug = c.get("slug") or ""
            for pf in c.get("piattaforme") or []:
                nome = pf.get("nome", "")
                link = ""
                if _build_affiliate_link:
                    # ⚠️ Lo slug della competizione fa da clickref: nei report
                    # Awin si vede QUALE pagina ha portato il clic. Non e' un
                    # dato personale, e' il nome di un torneo.
                    link = _build_affiliate_link(nome, title=slug) or ""
                if not link and _link_diretto_piattaforma:
                    link = _link_diretto_piattaforma(nome, "") or ""
                pf["link"] = link

                # Logo della piattaforma, se il file c'e'.
                #
                # ⚠️ Solo loghi delle PIATTAFORME, mai dei campionati: Serie A,
                # UEFA, Premier League, F1 e NBA sono marchi registrati e i
                # loro titolari fra i piu' attivi nel farli rispettare. I
                # loghi delle piattaforme si prendono invece dalle creativita'
                # ufficiali di Awin e Amazon Associates, che sono concesse in
                # licenza proprio per l'uso in affiliazione.
                #
                # Il nome del file si ricava dal nome della piattaforma, e si
                # mostra solo se esiste davvero: cosi' aggiungerne uno e'
                # copiare un file in static/loghi/, senza toccare il codice, e
                # se manca la pagina resta corretta col solo testo.
                _slugl = (nome.lower().replace("+", "-plus")
                          .replace(" ", "-").replace(".", ""))
                for _est in ("svg", "png"):
                    _rel = f"static/loghi/{_slugl}.{_est}"
                    if os.path.exists(os.path.join(
                            os.path.dirname(os.path.abspath(__file__)), _rel)):
                        pf["logo"] = "/" + _rel
                        break
        _sport_cache = voci
        # Un avviso nei log all'avvio: costa niente e intercetta il caso in
        # cui nessuno apra l'admin per mesi.
        _scadute = [c["slug"] for c in _sport_eta_dati(voci) if c["scaduta"]]
        if _scadute:
            log.warning(
                "sport: %d competizioni da riverificare (oltre %d giorni): %s",
                len(_scadute), SPORT_GIORNI_SOGLIA, ", ".join(_scadute),
            )
    except Exception as e:
        log.exception("sport: mappa diritti non caricata: %s", e)
        _sport_cache = []
    return _sport_cache


# ─── ETA' DEI DATI SPORTIVI ───────────────────────────────────────────────
# Il campo `verificato` nel YAML esiste da quando la sezione e' nata e fa gia'
# due mestieri: la pagina scrive "Diritti verificati il …" con le fonti, e la
# sitemap lo usa come `lastmod`. Mancava il terzo, cioe' quello che era scritto
# nelle regole che ci eravamo dati: *oltre i 90 giorni la pagina si segnala da
# sola*. Finora nessuno leggeva quella data per avvisare.
#
# ⚠️ L'avviso e' per CHI MANTIENE, non per chi legge. Una data vecchia non vuol
# dire che il dato sia sbagliato — i diritti TV durano anni — e mettere un
# "attenzione, informazione non aggiornata" sulla pagina pubblica spaventerebbe
# l'utente allontanandolo da una risposta quasi sempre ancora giusta. Sulla
# pagina resta la data nuda, che e' trasparenza; l'allarme sta in /admin/sport.
SPORT_GIORNI_SOGLIA = 90


def _sport_eta_dati(voci=None, soglia: int = None) -> list:
    """Le competizioni con l'eta' del loro dato, la piu' vecchia per prima.

    `voci` serve a chiamarla DURANTE il caricamento della cache, quando
    _sport_competizioni() non puo' ancora essere invocata senza ricorsione.
    """
    import datetime as _dt
    soglia = SPORT_GIORNI_SOGLIA if soglia is None else soglia
    if voci is None:
        voci = _sport_competizioni()
    oggi = _dt.date.today()

    fuori = []
    for c in voci:
        grezzo = c.get("verificato")
        data = None
        # ⚠️ PyYAML converte da solo le date ISO in datetime.date, ma una voce
        # scritta a mano fra virgolette resta stringa. Vanno accettate
        # entrambe: assumere un tipo solo vuol dire che il giorno in cui
        # qualcuno mette le virgolette il controllo smette di funzionare in
        # silenzio, che e' il modo peggiore di rompersi.
        if isinstance(grezzo, _dt.date):
            data = grezzo
        elif grezzo:
            try:
                data = _dt.date.fromisoformat(str(grezzo)[:10])
            except ValueError:
                data = None

        giorni = (oggi - data).days if data else None
        fuori.append({
            "slug":        c.get("slug") or "",
            "nome":        c.get("nome") or "",
            "sport":       c.get("sport") or "",
            "verificato":  data.isoformat() if data else "",
            "giorni":      giorni,
            "affidabilita": c.get("affidabilita") or "",
            # Una data assente o illeggibile conta come scaduta: non sapere da
            # quanto non si controlla e' peggio che saperlo vecchio.
            "scaduta":     (giorni is None) or (giorni > soglia),
        })

    # Prima le piu' urgenti. Le date mancanti in cima a tutte.
    fuori.sort(key=lambda x: (x["giorni"] is not None, -(x["giorni"] or 0)))
    return fuori


def _sport_per_slug(slug: str):
    for c in _sport_competizioni():
        if c.get("slug") == slug:
            return c
    return None


# ─── /partite-oggi-in-tv ──────────────────────────────────────────────────
#
# ⚠️ UNA sola URL aggiornata ogni giorno, non una pagina per partita.
#
# La differenza non e' editoriale, e' di indicizzazione. Misurato in Search
# Console il 26/11/2026: Googlebot passa sulle pagine profonde di questo
# dominio ogni 2-4 MESI. Una pagina "Napoli-Roma dove vederla" verrebbe letta
# settimane dopo la partita — e resterebbe poi in giro come URL morta. Un
# indirizzo solo che cambia tutti i giorni fa il contrario: piu' cambia, piu'
# spesso Googlebot torna, e l'autorita' si accumula invece di disperdersi su
# 380 pagine usa-e-getta. Vedi indicizzazione-storia-e-diagnosi.md.

# ⚠️ Due STRATI, non due file alternativi. Vedi _partite_righe_unite():
# il disco persistente porta il calendario che scrive il worker dall'API,
# il file del repo porta quello che solo una persona puo' sapere (le
# co-esclusive Sky, le coppe, le dirette in chiaro) e passa da git.
_PARTITE_REPO = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                             "sport", "partite.yaml")
_PARTITE_DISCO = os.environ.get("PARTITE_PATH") or ""
_partite_cache = None


def _fuso_italia():
    """Il fuso di Roma, con ripiego sul fuso del processo.

    ⚠️ Il server gira in UTC. Senza questa conversione una pagina che si
    chiama "partite di oggi" cambierebbe giorno all'una di notte italiana, e
    per un'ora ogni sera mostrerebbe gia' il programma del giorno dopo.

    ⚠️ 27/11: questa funzione era stata CANCELLATA per sbaglio riscrivendo il
    blocco qui sopra, e la pagina ha risposto 500 per una notte intera. La
    chiamata a riga ~7627 era rimasta. `python -m py_compile` non se ne
    accorge: un nome mancante e' un errore di esecuzione, non di sintassi.
    Da qui in poi, dopo ogni modifica a mano su main.py:
        python -m pyflakes main.py | grep undefined
    """
    try:
        from zoneinfo import ZoneInfo
        return ZoneInfo("Europe/Rome")
    except Exception as e:
        log.warning("partite: zoneinfo non disponibile, uso il fuso locale: %s", e)
        return None


def _partite_leggi(percorso) -> list:
    try:
        with open(percorso, encoding="utf-8") as f:
            return (_yaml.safe_load(f) or {}).get("partite") or []
    except FileNotFoundError:
        return []
    except Exception as e:
        log.error("partite: %s illeggibile (%s), ignorato", percorso, e)
        return []


def _partite_righe_unite() -> list:
    """Unisce i due strati: automatico sul disco, manuale nel repo.

    ⚠️ Due strati e non due file alternativi, perche' sanno cose diverse.

    - Il disco (`/data/partite.yaml`) lo scrive il worker del lunedi' dai
      dati dell'API: sa il CALENDARIO, cioe' quali partite si giocano e a
      che ora, e lo sa meglio di chiunque.
    - Il repo (`sport/partite.yaml`) lo scrivi a mano e passa da git: sa
      DOVE SI VEDONO — le co-esclusive Sky, le coppe europee che l'API
      gratuita non copre, le dirette in chiaro. Nessuna API ce lo dice.

    Quindi quando la stessa partita c'e' in tutti e due:
      · l'orario lo prende dal disco  (lo sa l'API)
      · `dove` e `chiaro` dal repo    (lo sai tu)

    ⚠️ Senza questa unione, modificare il file del repo e fare push non
    cambierebbe niente sul sito, perche' la pagina leggeva solo il disco.
    E' il buco che si era aperto spostando la scrittura sul disco
    persistente: la pagina funzionava, ma il modo di correggerla a mano era
    sparito senza che niente lo segnalasse.
    """
    if _yaml is None:
        return []

    auto = _partite_leggi(_PARTITE_DISCO) if _PARTITE_DISCO else []
    mano = _partite_leggi(_PARTITE_REPO)
    if not auto and not mano:
        log.warning("partite: nessuna delle due fonti leggibile, pagina vuota")
        return []

    def chiave(r):
        return (r.get("competizione"), r.get("casa"), r.get("ospite"))

    unite = {chiave(r): dict(r) for r in auto}
    for r in mano:
        k = chiave(r)
        if k in unite:
            fuso = dict(r)                       # il manuale fa da base
            fuso["inizio"] = unite[k].get("inizio") or r.get("inizio")
            unite[k] = fuso
        else:
            unite[k] = dict(r)

    log.info("partite: %d dal disco + %d dal repo = %d righe",
             len(auto), len(mano), len(unite))
    return list(unite.values())


def _partite_calendario() -> list:
    """Le partite dal YAML, arricchite con piattaforme e link affiliati.

    Restituisce una lista ordinata per orario. Ogni voce ha gia' dentro tutto
    quello che serve al template: niente lookup dentro i cicli Jinja.

    ⚠️ Una riga con una competizione che non esiste in diritti-italia.yaml
    viene SALTATA e segnalata nel log. Mostrarla senza il nome della
    competizione e senza i link significherebbe pubblicare una riga a meta',
    che e' peggio di non pubblicarla.
    """
    global _partite_cache
    if _partite_cache is not None:
        return _partite_cache
    if _yaml is None:
        _partite_cache = []
        return _partite_cache

    comp_per_slug = {c.get("slug"): c for c in _sport_competizioni()}
    fuori = []
    righe = _partite_righe_unite()
    if not righe:
        _partite_cache = []
        return _partite_cache

    for riga in righe:
        slug = riga.get("competizione") or ""
        comp = comp_per_slug.get(slug)
        if not comp:
            log.warning("partite: competizione '%s' non in diritti-italia.yaml, riga saltata", slug)
            continue
        try:
            quando = datetime.strptime(str(riga.get("inizio", "")).strip(),
                                       "%Y-%m-%d %H:%M")
        except ValueError:
            log.warning("partite: orario non valido '%s' su %s-%s, riga saltata",
                        riga.get("inizio"), riga.get("casa"), riga.get("ospite"))
            continue

        # Le piattaforme si prendono da quelle gia' risolte della competizione,
        # cosi' link affiliato e logo restano una cosa sola in tutto il sito.
        per_nome = {p.get("nome"): p for p in (comp.get("piattaforme") or [])}
        dove = []
        for nome in (riga.get("dove") or []):
            p = per_nome.get(nome)
            if not p:
                log.warning("partite: '%s' non e' fra le piattaforme di %s", nome, slug)
                dove.append({"nome": nome, "link": "", "logo": "", "accesso": ""})
                continue
            dove.append({"nome": nome, "link": p.get("link") or "",
                         "logo": p.get("logo") or "", "accesso": p.get("accesso") or ""})

        chiaro = riga.get("chiaro") or None
        if chiaro and not isinstance(chiaro, dict):
            # Tollerato ma normalizzato: in passato `chiaro` era un booleano.
            chiaro = {"canale": str(chiaro)}

        fuori.append({
            "slug_comp": slug,
            "competizione": comp.get("nome_breve") or comp.get("nome") or slug,
            "sport": comp.get("sport") or "",
            "casa": riga.get("casa") or "",
            "ospite": riga.get("ospite") or "",
            "quando": quando,
            "giorno": quando.date(),
            "ora": quando.strftime("%H:%M"),
            "dove": dove,
            "chiaro": chiaro,
        })

    fuori.sort(key=lambda v: v["quando"])
    _partite_cache = fuori
    log.info("partite: %d voci caricate", len(fuori))
    return _partite_cache


def _partite_meta() -> dict:
    """La `meta` piu' recente fra i due strati.

    ⚠️ `aggiornato` finisce in pagina: deve dire quando il dato e' stato
    toccato l'ultima volta, da chiunque. Prendere quella di un solo file
    direbbe al lettore che il calendario e' piu' vecchio di quanto sia —
    o, peggio, piu' fresco.
    """
    migliore, quando = {}, ""
    for p in (_PARTITE_DISCO, _PARTITE_REPO):
        if not p:
            continue
        try:
            with open(p, encoding="utf-8") as f:
                m = (_yaml.safe_load(f) or {}).get("meta") or {}
        except Exception:
            continue
        d = str(m.get("aggiornato") or "")
        if d >= quando:          # ISO: l'ordine alfabetico e' quello giusto
            migliore, quando = m, d
    return migliore


_GIORNI_IT = ("lunedì", "martedì", "mercoledì", "giovedì",
              "venerdì", "sabato", "domenica")
_MESI_IT = ("gennaio", "febbraio", "marzo", "aprile", "maggio", "giugno",
            "luglio", "agosto", "settembre", "ottobre", "novembre", "dicembre")


def _data_lunga(d) -> str:
    """'sabato 28 novembre'. Scritto a mano: locale.setlocale dipende da quali
    locale sono installate nell'immagine, e su Render non c'e' l'italiana."""
    return f"{_GIORNI_IT[d.weekday()]} {d.day} {_MESI_IT[d.month - 1]}"


@app.get("/partite-oggi-in-tv", response_class=HTMLResponse)
def partite_oggi_in_tv(request: Request):
    """Le partite di oggi e dei prossimi giorni, con dove vederle.

    ⚠️ La pagina non e' mai vuota per costruzione: se oggi non si gioca lo
    dice e mostra subito i prossimi giorni. Una pagina che certi giorni non ha
    contenuto e' una pagina che Google impara a non riscansionare.
    """
    tz = _fuso_italia()
    adesso = datetime.now(tz) if tz else datetime.now()
    oggi_d = adesso.date()

    tutte = _partite_calendario()
    oggi = [v for v in tutte if v["giorno"] == oggi_d]
    # Solo il futuro: una lista di partite di tre settimane fa non serve a
    # nessuno e fa sembrare la pagina abbandonata.
    prossime = [v for v in tutte if v["giorno"] > oggi_d]

    giorni = []
    for v in prossime:
        if not giorni or giorni[-1]["data"] != v["giorno"]:
            giorni.append({"data": v["giorno"],
                           "etichetta": _data_lunga(v["giorno"]),
                           "partite": []})
        giorni[-1]["partite"].append(v)

    return templates.TemplateResponse(
        request=request, name="partite_oggi.html",
        context={
            "request": request,
            "oggi": oggi,
            "oggi_etichetta": _data_lunga(oggi_d),
            "giorni": giorni,
            "meta": _partite_meta(),
        },
    )


# Ordine delle card nel carosello della home. Scritto a mano e non ricavato
# dal YAML perche' e' una scelta editoriale (quanto si cerca in Italia), non
# un dato: l'ordine alfabetico metterebbe l'ATP Tour davanti alla Serie A.
#
# ⚠️ Uno slug che non esiste piu' viene semplicemente saltato, la home non si
# rompe. Se ne aggiungi uno al YAML e vuoi vederlo qui, va aggiunto anche a
# questa lista.
# ─── Aggiornamento automatico del calendario (lunedì 05:00) ──────────────
#
# ⚠️ Perche' sul server e non sul PC: con l'orologio sul PC, a PC spento non
# succede niente. E' la stessa ragione per cui la coda social sta qui e non
# su `tierlist`, imparata a ottobre. Marco puo' essere via il lunedi'.
#
# Le 05:00 e non le 03:00 per non accavallarsi al refresh SEO, che gira
# lunedi' alle 03:00 e tocca lo stesso database.

_ap_modulo = None


def _carica_aggiorna_partite():
    """Carica aggiorna_partite.py dal suo percorso, non per nome.

    ⚠️ `import aggiorna_partite` falliva in produzione con "No module named":
    la cartella dell'app non e' nel sys.path, e dipende da come uvicorn viene
    avviato — una cosa che in locale funziona e sul server no. Partendo dal
    percorso di questo file il risultato non dipende piu' da chi ha lanciato
    il processo ne' da quale sia la cartella corrente.
    """
    global _ap_modulo
    if _ap_modulo is not None:
        return _ap_modulo
    import importlib.util
    percorso = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                            "aggiorna_partite.py")
    if not os.path.exists(percorso):
        raise FileNotFoundError(f"aggiorna_partite.py non trovato in {percorso}")
    spec = importlib.util.spec_from_file_location("aggiorna_partite", percorso)
    modulo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modulo)
    _ap_modulo = modulo
    return modulo


def _partite_aggiorna(trigger: str = "scheduler") -> dict:
    """Una corsa dell'aggiornamento. Ritorna il resoconto, non solleva mai.

    ⚠️ Chiama la STESSA funzione dello script da riga di comando
    (`aggiorna_partite.esegui`). Se qui ci fosse una seconda copia della
    logica, il comportamento a PC spento divergerebbe da quello provato a
    mano, e ce ne accorgeremmo solo il giorno in cui sbaglia.
    """
    token = os.environ.get("FOOTBALL_DATA_TOKEN", "")
    if not token:
        return {"saltato": "manca FOOTBALL_DATA_TOKEN"}
    destinazione = _PARTITE_DISCO or _PARTITE_REPO
    try:
        _ap = _carica_aggiorna_partite()
        # Se i controlli non passano, esegui() scrive una proposta invece del
        # file vero: la mettiamo accanto alla destinazione, sul disco
        # persistente, non nella cartella del repo che il riavvio azzera.
        e = _ap.esegui(token, giorni=9, partite_path=destinazione, pubblica=True,
                       proposta_path=destinazione + ".proposta")
    except SystemExit as ex:
        # esegui() puo' terminare il processo tramite sys.exit sugli errori di
        # rete: qui dentro sarebbe un suicidio del web server.
        return {"errore": f"uscita dallo script: {ex}"}
    except Exception as ex:
        log.exception("partite: aggiornamento fallito (%s)", trigger)
        return {"errore": str(ex)[:300]}

    global _partite_cache
    _partite_cache = None          # senza questo la pagina resta a ieri
    log.info("partite: aggiornamento %s — %d → %d, nuove %d, scritto %s",
             trigger, e["prima"], e["dopo"], len(e["aggiunte"]), e["scritto"])

    righe = [f"<b>Calendario partite aggiornato</b> ({trigger})",
             f"{e['prima']} → {e['dopo']} partite, {len(e['aggiunte'])} nuove"]
    for c in e["corretti"]:
        righe.append("orario cambiato — " + _tg_scappa(c))
    if e["guai"]:
        righe.append("\n⚠️ <b>NON pubblicato</b>, controlli non superati:")
        righe += ["• " + _tg_scappa(g) for g in e["guai"][:8]]
    if e["da_controllare"]:
        righe.append("\n<b>Da completare a mano</b> (co-esclusive Sky):")
        righe += [f"• {_tg_scappa(p['inizio'])} {_tg_scappa(p['casa'])}–"
                  f"{_tg_scappa(p['ospite'])}" for p in e["da_controllare"]]
    # ⚠️ Niente messaggio quando non e' cambiato niente: una notifica
    # settimanale che dice sempre "tutto uguale" si impara a ignorare, e
    # il giorno che dice qualcosa non la legge nessuno.
    if e["aggiunte"] or e["corretti"] or e["guai"]:
        try:
            _notifica_dettaglio("\n".join(righe))
        except Exception as ex:
            log.warning("partite: notifica Telegram fallita: %s", ex)
    return e


def _partite_worker():
    import time as _t
    while True:
        attesa = _seconds_until_next_monday_3am_rome() + 2 * 3600
        log.info("partite: prossimo aggiornamento fra %.1fh", attesa / 3600)
        _t.sleep(attesa)
        _partite_aggiorna("scheduler")


@app.on_event("startup")
def _avvia_partite_scheduler():
    if os.environ.get("DISABLE_PARTITE_REFRESH"):
        log.info("partite: scheduler disattivato da variabile d'ambiente")
        return
    if not os.environ.get("FOOTBALL_DATA_TOKEN"):
        # Un thread che ogni settimana scopre di non avere il token e' solo
        # rumore nei log: meglio dirlo una volta all'avvio.
        log.info("partite: scheduler non avviato (manca FOOTBALL_DATA_TOKEN)")
        return

    import threading as _th

    def _recupero():
        """Se il file e' piu' vecchio di sei giorni, aggiorna subito.

        ⚠️ Serve perche' Render riavvia il container quando vuole: senza
        recupero, un riavvio la domenica sera farebbe saltare il lunedi' e
        la pagina resterebbe ferma una settimana intera.
        """
        try:
            meta = _partite_meta()
            quando = str(meta.get("aggiornato") or "")
            vecchio = True
            if quando:
                try:
                    eta = (datetime.now().date()
                           - datetime.strptime(quando, "%Y-%m-%d").date()).days
                    vecchio = eta >= 6
                    log.info("partite: calendario aggiornato %d giorni fa", eta)
                except ValueError:
                    pass
            if vecchio:
                _partite_aggiorna("recupero_avvio")
        except Exception as e:
            log.warning("partite: recupero all'avvio fallito: %s", e)

    _th.Thread(target=_recupero, daemon=True, name="partite_recupero").start()
    _th.Thread(target=_partite_worker, daemon=True, name="partite_scheduler").start()
    log.info("partite: scheduler avviato (lunedì 05:00 Europe/Rome)")


_SPORT_HOME_ORDINE = [
    "serie-a", "champions-league", "formula-1", "motogp", "nba",
    "premier-league", "europa-league", "wimbledon", "giro-d-italia",
    "basket-serie-a",
]


def _sport_home_card() -> list:
    """Le competizioni da mostrare nel carosello della home.

    Restituisce solo i campi che servono alla card, non l'oggetto intero:
    la home non deve portarsi dietro faq, fonti e spiegazioni che non
    renderizza.
    """
    per_slug = {c.get("slug"): c for c in _sport_competizioni()}
    fuori = []
    for slug in _SPORT_HOME_ORDINE:
        c = per_slug.get(slug)
        if not c:
            continue
        fuori.append({
            "slug": slug,
            "nome": c.get("nome") or "",
            # ⚠️ Nome corto SOLO per la card, con ripiego su quello intero.
            # Non si accorcia `nome` nel YAML: quello finisce nel <title> e
            # nell'H1 della pagina competizione, dove "UEFA Champions League"
            # vale piu' di "Champions League" per chi cerca. Qui invece la
            # card e' larga 132px e il nome lungo manda a capo due volte,
            # schiacciando la riga delle piattaforme.
            "nome_breve": c.get("nome_breve") or c.get("nome") or "",
            "sport": c.get("sport") or "",
            "chiaro_completo": bool(c.get("chiaro_completo")),
            # Nome del file dentro static/sport/, quando esiste. Vuoto =>
            # la card ripiega sul disegno della disciplina. E' voluto che
            # sia facoltativo: cosi' le foto si aggiungono una alla volta
            # invece di dover essere tutte e venti pronte insieme.
            "immagine": c.get("immagine") or "",
            # Al massimo due nomi: la riga in fondo deve restare corta
            # anche con "Mediaset Infinity".
            "piattaforme": [p.get("nome", "")
                            for p in (c.get("piattaforme") or [])][:2],
        })
    return fuori


@app.get("/sport", response_class=HTMLResponse)
def sport_hub(request: Request):
    """Indice della sezione, raggruppato per disciplina.

    ⚠️ Serve soprattutto a non lasciare orfane le pagine competizione: senza
    un hub che le colleghi sarebbero raggiungibili solo dalla sitemap, che per
    Google e' un suggerimento e non un percorso.
    """
    comp = _sport_competizioni()
    if not comp:
        raise HTTPException(status_code=404)
    per_sport = {}
    for c in comp:
        per_sport.setdefault(c.get("sport", "altro"), []).append(c)
    return templates.TemplateResponse(
        request=request, name="sport_hub.html",
        context={"request": request, "per_sport": per_sport, "totale": len(comp)},
    )


@app.get("/sport/{slug}", response_class=HTMLResponse)
def sport_competizione(request: Request, slug: str):
    c = _sport_per_slug(slug)
    if not c:
        raise HTTPException(status_code=404)
    altre = [x for x in _sport_competizioni()
             if x.get("sport") == c.get("sport") and x.get("slug") != slug]
    return templates.TemplateResponse(
        request=request, name="sport_competizione.html",
        context={"request": request, "c": c, "altre": altre},
    )


# ─── Sitemap.xml ──────────────────────────────────────────────────────────
from fastapi.responses import Response, FileResponse


@app.get("/sw.js")
def service_worker():
    """
    Serve il service worker dalla root del sito.
    DEVE essere servito da / e non da /static/ perché il suo scope
    altrimenti sarebbe limitato a /static/*. Richiesto per le PWA.
    """
    sw_path = os.path.join(os.path.dirname(__file__), "static", "sw.js")
    return FileResponse(
        sw_path,
        media_type="application/javascript",
        headers={
            # No-cache sul SW stesso, così quando deployi il browser scarica subito la nuova versione
            "Cache-Control": "no-cache, no-store, must-revalidate",
            "Service-Worker-Allowed": "/",
        },
    )


@app.get("/installa", response_class=HTMLResponse)
def installa(request: Request):
    """Pagina dedicata per installare la PWA con istruzioni multi-piattaforma."""
    return templates.TemplateResponse(
        request=request,
        name="installa.html",
        context={"request": request},
    )


@app.get("/supporto", response_class=HTMLResponse)
def supporto(request: Request):
    """
    Pagina di assistenza: e' l'URL dichiarato su App Store e Play Store.

    ⚠️ A differenza di /privacy e /termini questa pagina e' indicizzabile, di
    proposito: Apple la apre davvero durante la revisione e si aspetta di
    trovarci un recapito. Prima dell'App Store nessuna pagina del sito
    mostrava un contatto — l'email compariva solo dentro il paragrafo 13 dei
    termini — ed e' il genere di dettaglio su cui i revisori rimandano indietro.
    """
    return templates.TemplateResponse(
        request=request,
        name="supporto.html",
        context={"request": request},
    )


@app.get("/dove-vedere", response_class=HTMLResponse)
def dove_vedere_hub(request: Request, tipo: str = "", p: int = 1):
    """Hub paginato di tutti i titoli con pagine SEO /dove-vedere/{slug}."""
    content_type = None
    if tipo == "film":
        content_type = "movie"
    elif tipo == "serie":
        content_type = "tv"

    page = max(1, p)
    per_page = 36

    items, total = list_seo_titles(content_type=content_type, page=page, per_page=per_page)
    total_pages = max(1, (total + per_page - 1) // per_page)

    # SEO: paginate (p>1) = noindex (thin duplicate del page 1).
    # page=1 con qualsiasi 'tipo' resta index: sono 3 viste distinte di valore
    # (/dove-vedere = all, /dove-vedere?tipo=film, /dove-vedere?tipo=serie).
    meta_robots = "noindex, follow" if page > 1 else "index, follow"

    return templates.TemplateResponse(
        request=request,
        name="dove_vedere_hub.html",
        context={
            "request": request,
            "items": items,
            "content_type": content_type,
            "page": page,
            "total_pages": total_pages,
            "total": total,
            "meta_robots": meta_robots,
        },
    )


# ─── La frase-risposta e i dati strutturati di /dove-vedere/{slug} ─────────
# ⚠️ UNA funzione sola per tutt'e tre le uscite: la frase in cima alla
# pagina, l'elenco che si vede, e le "offers" del JSON-LD. Se la frase e lo
# schema leggessero i provider per conto loro, il giorno in cui una delle due
# strade cambia la pagina direbbe a parole una cosa e nei dati strutturati
# un'altra — e nessuno se ne accorgerebbe, perche' i dati strutturati non si
# vedono guardando la pagina. E' la stessa trappola di poster.py: due strade
# per lo stesso dato non sono ridondanza, sono sicurezza falsa.
_MESI_IT = ("gennaio", "febbraio", "marzo", "aprile", "maggio", "giugno",
            "luglio", "agosto", "settembre", "ottobre", "novembre", "dicembre")


def _elenco_it(nomi) -> str:
    """['A','B','C'] -> 'A, B e C'. Un elenco separato da virgole non e' una
    frase, e qui serve una frase: e' il punto di tutto il lavoro."""
    nomi = [n for n in (nomi or []) if n]
    if not nomi:
        return ""
    if len(nomi) == 1:
        return nomi[0]
    return "%s e %s" % (", ".join(nomi[:-1]), nomi[-1])


def _disponibilita_streaming(titolo: str, providers) -> dict:
    """Frase in italiano + offerte schema.org + elenco noleggio, dalla stessa
    lettura dei provider.

    ⚠️ Unisce `rent` e `buy`. Il template mostrava solo `rent` sotto
    un'intestazione che dice "Noleggio o acquisto": `buy` veniva scaricato da
    TMDb e buttato via. Tenerli separati qui vorrebbe dire far dire alla
    frase una cosa diversa da quella che si legge sotto.

    ⚠️ Nelle offers NON va il link. Quelli che abbiamo sono link affiliati,
    marcati rel="sponsored" nell'HTML — nei dati strutturati quel marcatore
    non esiste, e un affiliato dichiarato come URL ufficiale di un'offerta e'
    una cosa che non si spiega bene a nessuno. Per chi legge lo schema la
    parte che conta e' quale piattaforma e con che formula, non dove si
    clicca.
    """
    providers = providers or {}
    flatrate = [p for p in (providers.get("flatrate") or []) if p.get("name")]

    # rent + buy, senza doppioni, nell'ordine in cui arrivano.
    noleggio, visti = [], {p.get("name") for p in flatrate}
    for p in (providers.get("rent") or []) + (providers.get("buy") or []):
        nome = p.get("name")
        if nome and nome not in visti:
            visti.add(nome)
            noleggio.append(p)

    nomi_flat = [p["name"] for p in flatrate]
    nomi_nol = [p["name"] for p in noleggio]

    # ⚠️ Nessun accordo di genere: il soggetto e' un titolo, e "Succession e'
    # incluso/inclusa" non si decide. "si puo' guardare" vale per tutti.
    if nomi_flat and nomi_nol:
        frase = ("%s si pu\u00f2 guardare con l'abbonamento a %s, oppure "
                 "noleggiare o acquistare su %s." % (titolo, _elenco_it(nomi_flat),
                                                     _elenco_it(nomi_nol)))
    elif nomi_flat:
        frase = "%s si pu\u00f2 guardare con l'abbonamento a %s." % (
            titolo, _elenco_it(nomi_flat))
    elif nomi_nol:
        frase = "%s si pu\u00f2 noleggiare o acquistare su %s." % (
            titolo, _elenco_it(nomi_nol))
    else:
        # ⚠️ Anche questa e' una risposta, non un buco: "non c'e'" e' esatta-
        # mente cio' che sta cercando chi fa la domanda.
        frase = ("%s al momento non \u00e8 disponibile su nessuna piattaforma "
                 "di streaming in Italia." % titolo)

    offerte = []
    for gruppo, categoria in ((flatrate, "subscription"), (noleggio, "rental")):
        for p in gruppo:
            offerte.append({
                "@type": "Offer",
                "category": categoria,
                "availability": "https://schema.org/InStock",
                "seller": {"@type": "Organization", "name": p["name"]},
            })

    try:
        from zoneinfo import ZoneInfo
        from datetime import datetime as _dt
        oggi = _dt.now(ZoneInfo("Europe/Rome"))
    except Exception:
        from datetime import datetime as _dt
        oggi = _dt.utcnow()

    # ⚠️ "Pagina aggiornata", non "disponibilita' verificata". get_detail_* ha
    # una cache (24h in memoria, 7 giorni su DB): quello che e' vero oggi e'
    # che la pagina e' stata costruita oggi, non che i cataloghi siano stati
    # riletti oggi. Scrivere la seconda cosa sarebbe una freschezza che non
    # abbiamo, ed e' il genere di dettaglio su cui una fonte si brucia.
    return {
        "frase": frase,
        "offerte": offerte,
        "noleggio": noleggio,
        "aggiornata_il": oggi.strftime("%Y-%m-%d"),
        "aggiornata_testo": "%d %s %d" % (oggi.day, _MESI_IT[oggi.month - 1], oggi.year),
    }


@app.get("/dove-vedere/{slug}", response_class=HTMLResponse)
def dove_vedere_detail(request: Request, slug: str):
    """Pagina SEO dedicata: dove vedere {titolo} in streaming."""
    item = get_title_by_slug(slug)
    if not item:
        # 404 esplicito invece di redirect: meglio per SEO
        return templates.TemplateResponse(
            request=request,
            name="dove_vedere_hub.html",
            context={
                "request": request,
                "items": [],
                "content_type": None,
                "page": 1,
                "total_pages": 1,
                "total": 0,
                "_not_found_slug": slug,
            },
            status_code=404,
        )

    # Costruisci poster URL (se in DB c'è solo il path)
    if item.get("poster_path"):
        poster_url = f"https://image.tmdb.org/t/p/w500{item['poster_path']}"
    else:
        poster_url = None

    # Detail completo da TMDb (cache 24h memoria + 7gg DB già attiva)
    if item["content_type"] == "tv":
        detail = get_detail_tv(item["tmdb_id"]) or {}
    else:
        detail = get_detail_movie(item["tmdb_id"]) or {}

    # Se TMDb ha info migliori per poster, usa quelle
    if not detail.get("poster_url") and poster_url:
        detail["poster_url"] = poster_url

    # Trova titoli simili dal DB SEO (da raccomandare con link interno)
    similar_titles = []
    try:
        # Strategia semplice: stesso content_type, alta popolarità, escluso self
        candidates, _ = list_seo_titles(
            content_type=item["content_type"],
            page=1,
            per_page=20
        )
        # Filtra fuori se stesso e prendi i primi 8 (non è raccomandazione algoritmica
        # ma copre il caso generale ed è utile per internal linking SEO)
        similar_titles = [c for c in candidates if c["slug"] != item["slug"]][:8]
    except Exception as e:
        # Sezione "altri titoli simili" è opzionale per la pagina dove-vedere.
        log.warning("dove_vedere: similar_titles fallback per slug=%s: %s", item.get("slug"), e)

    # Detection nuova stagione (solo TV, attiva se bump negli ultimi 60gg)
    season_bump = None
    if item["content_type"] == "tv":
        season_bump = get_seasons_bump_info(item["slug"])

    return templates.TemplateResponse(
        request=request,
        name="dove_vedere.html",
        context={
            "request": request,
            "item": item,
            "detail": detail,
            "similar_titles": similar_titles,
            "season_bump": season_bump,
            # Frase-risposta + offers dello schema, dalla stessa lettura.
            "disp": _disponibilita_streaming(item["title"],
                                             detail.get("providers")),
            # Link prova gratuita Prime (bounty 3 €) per la CTA
            "amazon_bounty_link": get_amazon_bounty_link("dove-vedere"),
        },
    )


@app.get("/come/{slug}", response_class=HTMLResponse)
def come_simili(request: Request, slug: str):
    """
    Pagina SEO 'Film/Serie come X': 12 alternative consigliate dall'algoritmo.
    URL pattern: /come/inception, /come/breaking-bad
    """
    item = get_title_by_slug(slug)
    if not item:
        # 404: titolo non in DB SEO. Reindirizza alla home con messaggio.
        # noindex perché è una 404 page (Google la rileverebbe come 404 dal
        # status_code comunque, ma esplicitarlo non guasta).
        return templates.TemplateResponse(
            request=request,
            name="dove_vedere_hub.html",
            context={
                "request": request,
                "items": [],
                "content_type": None,
                "page": 1,
                "total_pages": 1,
                "total": 0,
                "_not_found_slug": slug,
                "meta_robots": "noindex, follow",
            },
            status_code=404,
        )

    # Detail TMDb (cached) — solo per il titolo principale
    if item["content_type"] == "tv":
        detail = get_detail_tv(item["tmdb_id"]) or {}
    else:
        detail = get_detail_movie(item["tmdb_id"]) or {}

    # Fallback poster URL
    if not detail.get("poster_url") and item.get("poster_path"):
        detail["poster_url"] = f"https://image.tmdb.org/t/p/w500{item['poster_path']}"

    # 12 simili dall'algoritmo (cached 7gg)
    # Anti-OOM: se è un bot e la cache è miss, ritorna lista vuota invece di
    # triggerare l'engine recommend (che è il pezzo che fa esplodere la RAM).
    # Gli utenti reali continuano a generare la cache normalmente; i bot poi
    # leggeranno dalla cache calda. Pagina resta indicizzabile (titolo+detail ci sono).
    if _is_bot(request):
        from core.tmdb_cache import cache_get
        cache_key = f"seo:similar:v5:{item['content_type']}:{item['tmdb_id']}:12"
        cached = cache_get(cache_key)
        similar_items = cached if cached else []
    else:
        similar_items = get_similar_for_seo(slug, limit=12)

    return templates.TemplateResponse(
        request=request,
        name="come.html",
        context={
            "request": request,
            "item": item,
            "detail": detail,
            "similar_items": similar_items,
        },
    )


@app.get("/admin/refresh-seo")
def admin_refresh_seo(request: Request):
    """Esegue il refresh SEO completo (evergreen + new_releases + nuove stagioni).

    JSON endpoint legacy mantenuto per backward-compat. Dashboard HTML in /admin/seo.
    """
    if not _check_admin(request):
        return RedirectResponse(url="/admin", status_code=302)

    try:
        result = weekly_seo_refresh(trigger="admin_manual")
        return {"status": "ok", **result}
    except Exception as e:
        log.exception("admin_refresh_seo: %s", e)
        return {"status": "error", "message": str(e)}


@app.get("/admin/seo-stats")
def admin_seo_stats(request: Request):
    """Quante pagine SEO sono attualmente in DB (JSON, backward-compat)."""
    if not _check_admin(request):
        return RedirectResponse(url="/admin", status_code=302)

    return {
        "total": seo_titles_count(),
        "movies": list_seo_titles(content_type="movie", page=1, per_page=1)[1],
        "tv": list_seo_titles(content_type="tv", page=1, per_page=1)[1],
        **get_seo_stats(),
    }


@app.get("/admin/seo", response_class=HTMLResponse)
def admin_seo_dashboard(request: Request):
    """Dashboard SEO admin: stats aggregati + ultimo refresh + log esecuzioni + bottone manuale."""
    if not _check_admin(request):
        return RedirectResponse(url="/admin", status_code=302)

    stats = get_seo_stats()
    last = get_last_refresh_info()
    recent = list_recent_refresh_log(limit=10)

    # Calcola "age" del last_run per display (giorni)
    last_age_days = None
    if last and last.get("started_at"):
        last_age_days = (_time.time() - last["started_at"]) / 86400

    return templates.TemplateResponse(
        request=request,
        name="admin_seo.html",
        context={
            "request": request,
            "stats": stats,
            "last": last,
            "last_age_days": last_age_days,
            "recent": recent,
            "scheduler_disabled": bool(os.environ.get("DISABLE_SEO_REFRESH")),
            "http_token_set": bool(os.environ.get("SEO_REFRESH_TOKEN")),
        },
    )


@app.post("/admin/seo-refresh-now")
def admin_seo_refresh_now(request: Request):
    """Trigger manuale refresh dalla dashboard /admin/seo.
    Esegue in BACKGROUND (non blocca la response) per evitare timeout su pagina admin.
    """
    if not _check_admin(request):
        return RedirectResponse(url="/admin", status_code=302)

    # Esegui in background per non bloccare
    import threading
    threading.Thread(
        target=lambda: weekly_seo_refresh(trigger="admin_manual"),
        daemon=True,
        name="seo_manual_refresh"
    ).start()

    return RedirectResponse(url="/admin/seo?triggered=1", status_code=303)


@app.post("/admin/seo-refresh-trigger")
def admin_seo_refresh_http_trigger(request: Request, token: str = ""):
    """Endpoint HTTP per trigger esterno (cron-job.org, UptimeRobot, GitHub Actions, ecc.).

    Protetto da token segreto in env var SEO_REFRESH_TOKEN. Se la env var non è settata,
    l'endpoint è DISABILITATO (ritorna 403). Questo evita di esporre un trigger
    pubblico per errore.

    Esempio uso esterno:
      curl -X POST 'https://cosaguardo.com/admin/seo-refresh-trigger?token=XXX'

    Esegue in BACKGROUND e ritorna subito (200 + JSON) per evitare timeout del caller.
    """
    expected_token = os.environ.get("SEO_REFRESH_TOKEN", "")
    if not expected_token:
        return JSONResponse(
            status_code=403,
            content={"error": "endpoint disabled (SEO_REFRESH_TOKEN env not set)"}
        )
    # Confronto sicuro (constant-time)
    import hmac
    if not hmac.compare_digest(token, expected_token):
        return JSONResponse(status_code=403, content={"error": "invalid token"})

    import threading
    threading.Thread(
        target=lambda: weekly_seo_refresh(trigger="http_token"),
        daemon=True,
        name="seo_http_refresh"
    ).start()

    return JSONResponse(content={"status": "ok", "message": "refresh started in background"})


# ─── ADMIN REPORT (analytics dashboard, dati DB only) ────────────────────
@app.get("/admin/report", response_class=HTMLResponse)
def admin_report(request: Request, period: str = "7d"):
    """
    Dashboard analytics admin con metriche DB-only.

    GA4 NON è qui per scelta: setup richiede service account GCP e l'utente ha
    organization policy che blocca la chiave JSON. Dati GA4 (sessioni, sorgenti,
    pagine top) restano accessibili via 3 link diretti alla console GA4 nativa
    nel template.

    period: 'today' | '7d' | '30d' (default 7d). Validato dentro get_full_report.
    """
    if not _check_admin(request):
        return RedirectResponse(url="/admin", status_code=302)

    # Import locale: il modulo è light e si carica solo quando admin visita questa pagina
    from core.admin_metrics import get_full_report

    try:
        report = get_full_report(period)
    except Exception as e:
        log.exception("admin_report: get_full_report failed: %s", e)
        report = {"period": period, "period_label": "Errore", "error": str(e)}

    # GA4 deep-links verificati (formato documentato da google/site-kit-wp #6639):
    # - home: dashboard "Intelligent home" della property
    # - acquisition: Reports > Life cycle > Acquisition > Traffic Acquisition
    # - pages: Reports > Life cycle > Engagement > Pages and Screens
    GA4_PROPERTY_ID = "535320105"
    ga4_links = {
        "home": (
            f"https://analytics.google.com/analytics/web/#/p{GA4_PROPERTY_ID}/"
            "reports/intelligenthome"
        ),
        "acquisition": (
            f"https://analytics.google.com/analytics/web/#/p{GA4_PROPERTY_ID}/"
            "reports/explorer?params=_u..nav=maui&"
            "r=lifecycle-traffic-acquisition-v2&"
            "ruid=lifecycle-traffic-acquisition-v2,life-cycle,acquisition&"
            "collectionId=life-cycle"
        ),
        "pages": (
            f"https://analytics.google.com/analytics/web/#/p{GA4_PROPERTY_ID}/"
            "reports/explorer?params=_u..nav=maui&"
            "r=all-pages-and-screens&"
            "ruid=all-pages-and-screens,life-cycle,engagement&"
            "collectionId=life-cycle"
        ),
    }

    return templates.TemplateResponse(
        request=request,
        name="admin_report.html",
        context={
            "request": request,
            "report": report,
            "ga4_links": ga4_links,
            "ga4_property_id": GA4_PROPERTY_ID,
        },
    )


# ─── ADMIN CRESCITA (registrati → segnali → tornati, per origine) ─────────
#
# ⚠️ Questa rotta era sparita. Aggiunta il 07/10 (commit 083e791), si e' persa
# dentro una consegna del 13/10 che riguardava tutt'altro (la cache dei
# consigli, commit d29a080: 47 righe aggiunte, 74 rimosse). Nessuno se n'e'
# accorto per tre giorni, perche' una rotta che sparisce non rompe niente
# finche' non la apri: la pagina ha semplicemente cominciato a rispondere 404.
# Ripristinata identica all'originale.
@app.get("/admin/crescita", response_class=HTMLResponse)
def admin_crescita(request: Request, gruppo: str = "tutti"):
    """
    Per giorno di registrazione e origine: registrati, utenti che lasciano
    almeno un segnale e utenti che tornano, entro 7 giorni. Logica e
    definizioni in app/crescita.py.
    """
    if not _check_admin(request):
        return RedirectResponse(url="/admin", status_code=302)

    # Import locale come in /admin/report: si carica solo quando serve.
    from app.crescita import get_crescita

    try:
        c = get_crescita(gruppo)
    except Exception as e:
        log.exception("admin_crescita: get_crescita fallita: %s", e)
        c = {"error": str(e)}

    return templates.TemplateResponse(
        request=request,
        name="admin_crescita.html",
        context={"request": request, "c": c},
    )


@app.get("/admin/debug-come/{slug}")
def admin_debug_come(request: Request, slug: str):
    """
    Diagnostico /come/{slug}: mostra cosa restituisce ogni step.
    NON cachato — esegue tutto live per debugging.
    """
    if not _check_admin(request):
        return RedirectResponse(url="/admin", status_code=302)

    # Step 1: trovo il titolo
    item = get_title_by_slug(slug)
    if not item:
        return {"error": f"slug '{slug}' non trovato in seo_titles"}

    out = {
        "slug": slug,
        "item": {k: v for k, v in item.items() if k != "overview"},
        "steps": {}
    }

    # Step 2: chiamo l'algoritmo
    title = item["title"]
    content_type = item["content_type"]

    try:
        if content_type == "tv":
            from core.recommendation_tv import recommend_tv_from_seed_titles
            res = recommend_tv_from_seed_titles([title], top_k=17)
        else:
            from core.recommendation_api import recommend_from_seed_titles
            res = recommend_from_seed_titles([title], top_k=17)

        recs = res.get("recommendations", []) or []
        out["steps"]["1_motore"] = {
            "candidati": len(recs),
            "resolved_seeds": len(res.get("resolved_seeds", []) or []),
            "missing_titles": res.get("missing_titles", []) or [],
            "primi_3": [
                {"title": r.get("title"), "tv_id": r.get("tv_id"), "tmdb_id": r.get("tmdb_id"),
                 "poster_path": r.get("poster_path")}
                for r in recs[:3]
            ],
        }
    except Exception as e:
        import traceback
        log.exception("admin_debug_come step 1 (motore): %s", e)
        out["steps"]["1_motore_ERROR"] = {"error": str(e), "traceback": traceback.format_exc()}

    # Step 3: TMDb similar/recommended (per fallback)
    tmdb_id = item.get("tmdb_id")
    try:
        if content_type == "tv":
            from core.recommendation_tv import get_similar_tv, get_recommended_tv
            sim = get_similar_tv(tmdb_id, limit=20) or []
            rec = get_recommended_tv(tmdb_id, limit=20) or []
            out["steps"]["2_tmdb_fallback"] = {
                "similar": len(sim),
                "recommended": len(rec),
                "primi_3_similar": [{"title": x.get("title"), "tv_id": x.get("tv_id"),
                                     "poster_path": x.get("poster_path")} for x in sim[:3]],
                "primi_3_recommended": [{"title": x.get("title"), "tv_id": x.get("tv_id"),
                                         "poster_path": x.get("poster_path")} for x in rec[:3]],
            }
        else:
            from core.recommendation_api import get_similar_movies_tmdb
            sim = get_similar_movies_tmdb(tmdb_id, limit=20) or []
            out["steps"]["2_tmdb_fallback"] = {
                "similar": len(sim),
                "primi_3": [{"title": x.get("title"), "tmdb_id": x.get("tmdb_id"),
                             "poster_path": x.get("poster_path")} for x in sim[:3]],
            }
    except Exception as e:
        import traceback
        log.exception("admin_debug_come step 2 (tmdb): %s", e)
        out["steps"]["2_tmdb_ERROR"] = {"error": str(e), "traceback": traceback.format_exc()}

    # Step 4: chiamata completa
    try:
        from core.seo_pages import _compute_similar_for_seo
        final = _compute_similar_for_seo(item, limit=12)
        out["steps"]["3_finale"] = {
            "totali": len(final),
            "primi_5": [{"title": x["title"], "tmdb_id": x["tmdb_id"],
                         "has_poster": bool(x["poster_url"])} for x in final[:5]],
        }
    except Exception as e:
        import traceback
        log.exception("admin_debug_come step 3 (finale): %s", e)
        out["steps"]["3_finale_ERROR"] = {"error": str(e), "traceback": traceback.format_exc()}

    # Step 5: cache check — c'è una entry stale?
    try:
        import sqlite3 as _sql
        conn = _sql.connect(os.environ.get("DATABASE_PATH") or "app/cosaguardo.db", timeout=3)
        cur = conn.execute(
            "SELECT cache_key, length(value_json), expires_at FROM tmdb_cache WHERE cache_key LIKE ?",
            (f"seo:similar:%:{content_type}:{tmdb_id}:%",)
        )
        out["steps"]["4_cache"] = [
            {"key": r[0], "size_bytes": r[1], "expires_at": r[2]}
            for r in cur.fetchall()
        ]
        conn.close()
    except Exception as e:
        log.exception("admin_debug_come step 4 (cache): %s", e)
        out["steps"]["4_cache_ERROR"] = str(e)

    return out


@app.get("/admin/cache-purge-come/{slug}")
def admin_cache_purge_come(request: Request, slug: str):
    """Cancella TUTTE le entry cache /come per uno slug specifico (tutte le versioni v1, v2, ...)."""
    if not _check_admin(request):
        return RedirectResponse(url="/admin", status_code=302)

    item = get_title_by_slug(slug)
    if not item:
        return {"error": f"slug '{slug}' non trovato"}

    try:
        import sqlite3 as _sql
        conn = _sql.connect(os.environ.get("DATABASE_PATH") or "app/cosaguardo.db", timeout=3)
        cur = conn.execute(
            "DELETE FROM tmdb_cache WHERE cache_key LIKE ?",
            (f"seo:similar:%:{item['content_type']}:{item['tmdb_id']}:%",)
        )
        deleted = cur.rowcount
        conn.commit()
        conn.close()

        # Pulisco anche cache memoria L1
        from core.tmdb_cache import _mem_cache, _mem_lock
        with _mem_lock:
            keys_to_remove = [k for k in _mem_cache.keys()
                              if k.startswith("seo:similar:") and f":{item['tmdb_id']}:" in k]
            for k in keys_to_remove:
                _mem_cache.pop(k, None)

        return {
            "status": "ok",
            "slug": slug,
            "tmdb_id": item["tmdb_id"],
            "deleted_db_rows": deleted,
            "cleared_memory_keys": len(keys_to_remove),
        }
    except Exception as e:
        log.exception("admin_cache_purge_come fallita per slug=%s: %s", slug, e)
        return {"error": str(e)}


@app.get("/admin/memory-stats")
def admin_memory_stats(request: Request):
    """
    Statistiche memoria del processo Python.
    Utile per diagnosticare OOM crashes su Render.
    """
    if not _check_admin(request):
        return RedirectResponse(url="/admin", status_code=302)

    try:
        import resource, sys
        # Memoria max usata dal processo (in KB su Linux, bytes su macOS)
        rss_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        rss_mb = round(rss_kb / 1024, 1)  # Linux: KB → MB

        # Cache memoria
        from core.tmdb_cache import _mem_cache, _mem_lock, MAX_MEMORY_KEYS
        with _mem_lock:
            cache_count = len(_mem_cache)
            # Stima dimensione cache (rough — usa sys.getsizeof sui values)
            try:
                cache_size_bytes = sum(sys.getsizeof(v) for v in _mem_cache.values())
                cache_size_mb = round(cache_size_bytes / (1024*1024), 2)
            except (TypeError, AttributeError) as e:
                # getsizeof non supporta certi tipi custom: -1 = non calcolabile.
                log.debug("admin_memory_stats: getsizeof fallita: %s", e)
                cache_size_mb = -1

        return {
            "process_rss_mb": rss_mb,
            "render_starter_limit_mb": 512,
            "process_pct_used": round(100 * rss_mb / 512, 1),
            "cache_memory": {
                "count": cache_count,
                "max_allowed": MAX_MEMORY_KEYS,
                "estimated_size_mb": cache_size_mb,
            },
            "warning": "Process > 80% del limite" if rss_mb > 410 else None,
        }
    except Exception as e:
        log.exception("admin_memory_stats fallita: %s", e)
        return {"error": str(e)}


# ─── Cache sitemap (1h TTL — non cambia spesso) ────────────────────────
_sitemap_cache: dict = {"xml": None, "ts": 0.0}
_SITEMAP_TTL = 3600  # 1 ora


@app.get("/robots.txt")
def robots_txt():
    """
    robots.txt — istruzioni per i crawler. Strategia:
    - BLOCCA i crawler di ADDESTRAMENTO (GPTBot, ClaudeBot, CCBot, ecc.):
      prendono il contenuto e non restituiscono niente.
    - PERMETTE i crawler di RECUPERO (OAI-SearchBot, Claude-SearchBot,
      PerplexityBot e i rispettivi *-User): scaricano la pagina perche' un
      utente ha appena fatto una domanda, e la risposta porta il link.
      ⚠️ Fino al 16/12/2026 erano trattati come gli altri, cioe' bloccati:
      era l'unica cosa che teneva CosaGuardo fuori dalle risposte degli
      assistenti. Vedi il commento esteso nel corpo del file.
    - BLOCCA SEO crawler aggressivi (Semrush, Ahrefs, MJ12, DotBot) che
      analizzano backlink senza aggiungere valore.
    - PERMETTI Googlebot, Bingbot e altri search engine utili (necessari per
      indicizzazione = traffico organico).
    - Per il resto del mondo: Allow / con Crawl-delay 5s per evitare bot
      educati che abusano della frequenza.

    Nota: robots.txt è "raccomandato", non vincolante. I bot maleducati lo
    ignorano. Per quelli c'è il middleware UA-blocker in main.py.
    """
    content = """# ─── Crawler AI di ADDESTRAMENTO: chiusi ────────────────────────────────
# Prendono il contenuto per allenare un modello e non restituiscono
# niente: nessun link, nessuna citazione, nessuna visita. Bloccarli non
# costa traffico.
User-agent: GPTBot
Disallow: /

User-agent: anthropic-ai
Disallow: /

User-agent: ClaudeBot
Disallow: /

User-agent: Claude-Web
Disallow: /

User-agent: Google-Extended
Disallow: /

User-agent: CCBot
Disallow: /

User-agent: cohere-ai
Disallow: /

User-agent: Meta-ExternalAgent
Disallow: /

User-agent: Bytespider
Disallow: /

User-agent: ImagesiftBot
Disallow: /

User-agent: Diffbot
Disallow: /

User-agent: Omgilibot
Disallow: /

User-agent: FacebookBot
Disallow: /

User-agent: Applebot-Extended
Disallow: /

User-agent: Amazonbot
Disallow: /

# ─── Crawler AI di RECUPERO: aperti ─────────────────────────────────────
# ⚠️ Non sono la stessa cosa di quelli qui sopra, e fino al 16/12/2026
# erano trattati uguale — era l'unica cosa che teneva CosaGuardo fuori
# dalle risposte degli assistenti. Questi scaricano la pagina PERCHE' un
# utente ha appena fatto una domanda, e la risposta porta il link:
# bloccarli non e' difendersi dallo scraping, e' rifiutare la visita.
#
# Tre ruoli per fornitore, da non confondere:
#   OpenAI     GPTBot (addestramento) · OAI-SearchBot (indice di ricerca)
#              · ChatGPT-User (legge la pagina su richiesta di un utente)
#   Anthropic  ClaudeBot · Claude-SearchBot · Claude-User
#   Perplexity  —        · PerplexityBot    · Perplexity-User
#
# ⚠️ ChatGPT-User e Perplexity-User, per ammissione dei loro stessi
# produttori, non rispettano in modo affidabile questo file: per loro
# quello che e' scritto qui vale poco. Conta per gli altri.
#
# ⚠️ Le esclusioni qui sotto RICALCANO _EDGE_PROTECTED_PREFIXES, non sono
# una scelta editoriale: /film/, /serie/ e /persona/ passano solo da IT e
# questi crawler leggono da datacenter americani. Permetterli li' vorrebbe
# dire mandarli a sbattere contro un 403 a ogni richiesta, che e' peggio di
# un divieto pulito. Sono anche la parte del sito tenuta fuori dalla
# scansione dal 02/12 (vedi il commento piu' sotto): le pagine giuste su
# cui mandarli sono /dove-vedere/, /migliori-* e /sport.
User-agent: OAI-SearchBot
User-agent: ChatGPT-User
User-agent: Claude-SearchBot
User-agent: Claude-User
User-agent: PerplexityBot
User-agent: Perplexity-User
User-agent: MistralAI-User
Allow: /
Disallow: /film/
Disallow: /serie/
Disallow: /persona/
Disallow: /admin/
Disallow: /api/
Disallow: /static/sw.js
Disallow: /tmdb-id
Disallow: /watch-providers
Disallow: /feedback
Disallow: /profilo
Disallow: /login
Disallow: /register
Disallow: /logout
Disallow: /save-feedback
Disallow: /home-picks

# ─── SEO/marketing crawler aggressivi ───────────────────────────────────
User-agent: SemrushBot
Disallow: /

User-agent: AhrefsBot
Disallow: /

User-agent: MJ12bot
Disallow: /

User-agent: DotBot
Disallow: /

User-agent: BLEXBot
Disallow: /

User-agent: PetalBot
Disallow: /

User-agent: SeznamBot
Disallow: /

User-agent: DataForSeoBot
Disallow: /

User-agent: SerpstatBot
Disallow: /

User-agent: MegaIndex
Disallow: /

# ─── Default: Allow tutti gli altri (Googlebot, Bingbot, ecc.) ──────────
User-agent: *
Allow: /
Crawl-delay: 5

# ⚠️ Schede del catalogo: fuori dalla scansione (02/12/2026).
#
# /film/{id} e /serie/{id} esistono per gli utenti, e sono una pagina per
# ciascuno del oltre un milione di titoli TMDb. Non sono in sitemap, e quando
# il titolo e' fra i curati la scheda fa gia' canonical verso
# /dove-vedere/{slug}. Ma restavano scansionabili, ed erano le 130.000 righe
# "Esclusa in base al tag noindex" del report.
#
# Un Product Expert Diamante sulla community Search Central, thread 479770842:
# "Non c'e' alcun dubbio sul fatto che consentire la scansione e/o peggio
# ancora l'indicizzazione delle schede del catalogo possa avere una ricaduta
# negativa sul ranking, quindi intervenire perche' cio' non avvenga e'
# comunque un bene". Il punto e' che `noindex` esclude dall'indicizzazione ma
# NON dall'esistenza: quelle pagine venivano comunque scansionate e
# contribuivano alla valutazione del dominio.
#
# ⚠️ IL PREZZO, da sapere: bloccate qui, Googlebot non potra' piu' leggere il
# loro `noindex`. E' la stessa trappola che nel 2026 e' costata dieci
# settimane (un noindex vale solo se il crawler riesce a leggere la pagina).
# Si accetta adesso perche' la ripulitura e' gia' avvenuta: all'1/12 le
# indicizzate su TUTTO il dominio erano 6, quindi non c'e' quasi nulla in
# indice che resterebbe bloccato dentro. Non si sarebbe potuto fare a maggio.
Disallow: /film/
Disallow: /serie/

# Aree private/tecniche da non indicizzare anche per i bot leciti
Disallow: /admin/
Disallow: /api/
Disallow: /static/sw.js
Disallow: /tmdb-id
Disallow: /watch-providers
Disallow: /feedback
Disallow: /profilo
Disallow: /login
Disallow: /register
Disallow: /logout
Disallow: /save-feedback
Disallow: /home-picks

Sitemap: https://cosaguardo.com/sitemap.xml
"""
    return Response(content=content, media_type="text/plain")


@app.get("/sitemap.xml")
def sitemap():
    """
    Sitemap dinamica cached 1h.
    Include: pagine statiche + hub + tutti gli slug /dove-vedere/ e /come/.
    NON fa chiamate TMDb live (per affidabilità verso Google crawler).
    """
    # Cache check (1h TTL)
    import time as _t
    now = _t.time()
    if _sitemap_cache["xml"] and (now - _sitemap_cache["ts"]) < _SITEMAP_TTL:
        return Response(content=_sitemap_cache["xml"], media_type="application/xml")

    base = "https://cosaguardo.com"
    today = datetime.now().strftime("%Y-%m-%d")

    # Pagine statiche
    static_urls = [
        ("",                 "daily",   "1.0"),
        ("/dove-vedere",     "daily",   "0.9"),
        # ⚠️ /dove-vedere?tipo=film e ?tipo=serie sono stati tolti dalla
        # sitemap il 12/11/2026. Sono filtri della stessa pagina, non pagine
        # distinte, e da quando base.html emette il canonical su
        # `request.url.path` entrambe dichiarano /dove-vedere come originale.
        # Lasciarle qui vorrebbe dire dichiararle pagine a se' nella sitemap e
        # negarlo nell'HTML: Google segue il canonical e conta la sitemap come
        # inaffidabile.
        ("/installa",        "monthly", "0.5"),
        ("/supporto",        "monthly", "0.5"),
        ("/privacy",         "yearly",  "0.3"),
        ("/termini",         "yearly",  "0.3"),
    ]

    # Pagine /piattaforma/{slug} — 10 hub piattaforme con contenuti curati
    try:
        from core.recommendation_api import PLATFORM_SLUGS
        for slug in PLATFORM_SLUGS:
            static_urls.append((f"/piattaforma/{slug}", "daily", "0.8"))
    except (ImportError, AttributeError) as e:
        # Modulo non installato o costante rinominata: sitemap parziale è meglio di crash.
        log.warning("sitemap: PLATFORM_SLUGS import fallito: %s", e)

    # Pagine /migliori-* — 60 pagine SEO programmatiche
    static_urls.append(("/migliori", "weekly", "0.7"))
    static_urls.append(("/sport", "weekly", "0.8"))
    # ⚠️ L'unica pagina del sito che cambia davvero ogni giorno: `daily` qui
    # e' un'informazione vera, non un'ottimizzazione. Google usa
    # l'affidabilita' di questi campi per decidere se fidarsi, e finora li
    # abbiamo sempre dichiarati onesti.
    static_urls.append(("/partite-oggi-in-tv", "daily", "0.9"))
    try:
        from core.recommendation_api import iter_all_best_combos
        for slug, _, _, _ in iter_all_best_combos():
            static_urls.append((f"/migliori-{slug}", "weekly", "0.65"))
    except (ImportError, AttributeError) as e:
        log.warning("sitemap: iter_all_best_combos import fallito: %s", e)

    # Tutti gli slug /dove-vedere/* e /come/* dal DB locale (~750+750)
    seo_entries = []
    try:
        seo_entries = list_all_slugs_for_sitemap()
    except Exception as e:
        # DB SEO momentaneamente non leggibile: sitemap senza queste 1500 URL
        # è meglio di crash totale (Google riprende al fetch successivo).
        log.warning("sitemap: list_all_slugs_for_sitemap fallita: %s", e)

    xml_parts = ['<?xml version="1.0" encoding="UTF-8"?>',
                 '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">']

    # 1. Pagine statiche
    #
    # ⚠️ Il `lastmod` NON e' piu' `today` per tutte. Lo era, e significava
    # dichiarare a Google "modificata oggi" ogni singolo giorno anche per
    # /privacy e /termini, che nella riga accanto dichiarano changefreq
    # "yearly": una contraddizione dentro la stessa riga XML.
    #
    # Google usa l'affidabilita' del lastmod per decidere se fidarsi del
    # lastmod di TUTTO il sito. Rovinarlo qui vuol dire rovinarlo anche per le
    # ~1.900 pagine dal DB, che il loro `updated_at` vero ce l'hanno — ed e'
    # proprio il segnale che serve adesso che la sitemap ha ripreso a essere
    # letta dopo sei mesi.
    #
    # Regola: il lastmod si dichiara SOLO dove e' vero. Le pagine "daily" si
    # rigenerano davvero ogni giorno da TMDb, quindi per loro `today` e'
    # corretto. Per le altre non sappiamo quando sono cambiate l'ultima volta,
    # e il tag si omette: nelle specifiche e' facoltativo, e un lastmod
    # assente vale piu' di uno falso.
    for path, freq, priority in static_urls:
        _lastmod = f"<lastmod>{today}</lastmod>" if freq == "daily" else ""
        xml_parts.append(
            f"  <url><loc>{base}{path}</loc>{_lastmod}"
            f"<changefreq>{freq}</changefreq><priority>{priority}</priority></url>"
        )

    # 1b. Sezione sport.
    # ⚠️ `lastmod` e' il campo `verificato`, cioe' il giorno in cui i diritti
    # sono stati controllati a mano — NON la data di oggi. Dichiarare "cambiata
    # oggi" ogni giorno e' il modo piu' rapido per far ignorare a Google il
    # lastmod di tutto il sito, proprio il segnale che qui serve.
    for _c in _sport_competizioni():
        _slug = _c.get("slug")
        if not _slug:
            continue
        _ver = str(_c.get("verificato") or "")[:10] or today
        xml_parts.append(
            f"  <url><loc>{base}/sport/{_slug}</loc><lastmod>{_ver}</lastmod>"
            f"<changefreq>monthly</changefreq><priority>0.7</priority></url>"
        )

    # 2. Pagine /dove-vedere/{slug}
    for slug, ctype, updated_at in seo_entries:
        try:
            lastmod = datetime.fromtimestamp(updated_at).strftime("%Y-%m-%d") if updated_at else today
        except (ValueError, OSError, TypeError):
            # Timestamp invalido (None/0/negativo/troppo grande): default a oggi.
            lastmod = today
        xml_parts.append(
            f"  <url><loc>{base}/dove-vedere/{slug}</loc><lastmod>{lastmod}</lastmod>"
            f"<changefreq>weekly</changefreq><priority>0.7</priority></url>"
        )

    # 3. Pagine /come/{slug}
    for slug, ctype, updated_at in seo_entries:
        try:
            lastmod = datetime.fromtimestamp(updated_at).strftime("%Y-%m-%d") if updated_at else today
        except (ValueError, OSError, TypeError):
            lastmod = today
        xml_parts.append(
            f"  <url><loc>{base}/come/{slug}</loc><lastmod>{lastmod}</lastmod>"
            f"<changefreq>monthly</changefreq><priority>0.6</priority></url>"
        )

    xml_parts.append("</urlset>")
    xml = "\n".join(xml_parts)

    # Salva in cache
    _sitemap_cache["xml"] = xml
    _sitemap_cache["ts"]  = now

    return Response(content=xml, media_type="application/xml")
# ──────────────────────────────────────────────────────────────────────────


@app.get("/privacy", response_class=HTMLResponse)
def privacy(request: Request):
    return templates.TemplateResponse(request=request, name="privacy.html", context={"request": request})


@app.get("/termini", response_class=HTMLResponse)
def termini(request: Request):
    return templates.TemplateResponse(request=request, name="termini.html", context={"request": request})


@app.get("/come-funziona", response_class=HTMLResponse)
def come_funziona(request: Request):
    """
    Pagina "Come funziona CosaGuardo": valore proposition + 3 step + diff vs
    competitor + FAQ con schema.org/FAQPage per rich snippet Google.
    SEO target: "come funziona cosaguardo", "consigli film personalizzati",
    "cosa guardare stasera algoritmo".
    """
    return templates.TemplateResponse(
        request=request, name="come_funziona.html", context={"request": request}
    )


@app.get("/cosa-serve")
def cosa_serve():
    """Pagina rimossa (12/11/2026).

    Era raggiungibile solo dal menu laterale e non portava valore: il tipo di
    pagina che Google marca "Scansionata, attualmente non indicizzata" e che
    pesa sul giudizio di tutto il dominio.

    ⚠️ Risponde 410 e non 404: 404 significa "non trovata, forse torna" e
    Google la ritenta a lungo, 410 significa "rimossa" e la toglie
    dall'indice prima. La rotta va quindi TENUTA cosi' com'e': cancellarla
    la farebbe tornare un 404 e vanificherebbe la rimozione.

    ⚠️ Non era nella sitemap, quindi non c'e' niente da togliere la'.
    """
    return HTMLResponse(
        content=(
            "<!doctype html><html lang=\"it\"><head><meta charset=\"utf-8\">"
            "<meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">"
            "<meta name=\"robots\" content=\"noindex\">"
            "<title>Pagina rimossa — CosaGuardo</title></head>"
            "<body style=\"font-family:system-ui,sans-serif;max-width:32rem;"
            "margin:4rem auto;padding:0 1rem;line-height:1.6\">"
            "<h1>Questa pagina non c'è più</h1>"
            "<p>L'abbiamo rimossa. Per trovare dove vedere un film o una serie, "
            "parti da <a href=\"/\">CosaGuardo</a>.</p>"
            "</body></html>"
        ),
        status_code=410,
    )




@app.get("/admin/db-cache-stats")
def admin_db_cache_stats(request: Request):
    """Statistiche tabella tmdb_cache (count, size, expired, pct cap)."""
    if not _check_admin(request):
        return RedirectResponse(url="/admin", status_code=302)
    from core.tmdb_cache import cache_db_count_and_size
    return cache_db_count_and_size()


@app.get("/admin/db-cache-trim")
def admin_db_cache_trim(request: Request, keep: int = 30000):
    """
    Trim manuale: cancella entry più vecchie finché ne restano solo `keep`.
    Esegue DELETE a batch da 5000 righe per evitare timeout SQLite.
    Esempio: /admin/db-cache-trim?keep=20000

    Se la risposta ha "partial": true, rilancia la stessa URL per continuare.
    """
    if not _check_admin(request):
        return RedirectResponse(url="/admin", status_code=302)
    if keep < 1000 or keep > 100000:
        return {"error": "keep deve essere tra 1000 e 100000"}
    from core.tmdb_cache import cache_db_trim_to, cache_db_count_and_size
    trim_result = cache_db_trim_to(keep)
    after = cache_db_count_and_size()
    return {"status": "ok", "trim": trim_result, "after": after}


@app.get("/admin/db-vacuum")
def admin_db_vacuum(request: Request):
    """
    Esegue VACUUM sul DB SQLite per recuperare spazio fisico post-trim.
    Operazione bloccante: il sito può rispondere lentamente per 30-90 secondi.
    Lancia in momenti di basso traffico.

    Richiede ~1× la dimensione attuale del DB libera sul disco.
    Verificalo prima con: /admin/db-cache-stats e Render Disk metrics.
    """
    if not _check_admin(request):
        return RedirectResponse(url="/admin", status_code=302)
    from core.tmdb_cache import db_vacuum
    return db_vacuum()


@app.get("/admin/perf-stats")
def admin_perf_stats(request: Request, sort: str = "avg"):
    """
    Riassunto performance per route pattern dall'avvio del processo.
    Resetta a ogni restart Render. Ordinabile via ?sort=avg|max|count|slow.

    Esempio: /admin/perf-stats?sort=avg → route più lente in media (target principale)
             /admin/perf-stats?sort=slow → route che superano più spesso 500ms
             /admin/perf-stats?sort=count → route più chiamate
    """
    if not _check_admin(request):
        return RedirectResponse(url="/admin", status_code=302)

    with _perf_stats_lock:
        snapshot = {k: dict(v) for k, v in _perf_stats.items()}

    rows = []
    for route, s in snapshot.items():
        avg = s["total_ms"] / s["count"] if s["count"] else 0
        rows.append({
            "route": route,
            "count": s["count"],
            "avg_ms": round(avg, 1),
            "max_ms": s["max_ms"],
            "slow_count": s["slow_count"],
            "slow_pct": round(100 * s["slow_count"] / s["count"], 1) if s["count"] else 0,
            "bot": s["bot_count"],
            "usr": s["usr_count"],
            "last_status": s["last_status"],
        })

    sort_keys = {
        "avg":   lambda r: -r["avg_ms"],
        "max":   lambda r: -r["max_ms"],
        "count": lambda r: -r["count"],
        "slow":  lambda r: -r["slow_count"],
    }
    rows.sort(key=sort_keys.get(sort, sort_keys["avg"]))

    return {
        "slow_threshold_ms": _PERF_SLOW_MS,
        "patterns_tracked": len(rows),
        "sorted_by": sort,
        "routes": rows,
    }


@app.get("/admin/perf-reset")
def admin_perf_reset(request: Request):
    """Resetta i contatori perf-stats. Utile per fare misure pulite di una sessione."""
    if not _check_admin(request):
        return RedirectResponse(url="/admin", status_code=302)
    with _perf_stats_lock:
        cleared = len(_perf_stats)
        _perf_stats.clear()
    return {"status": "ok", "cleared_patterns": cleared}


@app.get("/admin/flush-cache")
def admin_flush_cache(request: Request):
    """Svuota tutte le cache in-memory. Solo admin loggato."""
    if not _check_admin(request):
        return RedirectResponse(url="/admin", status_code=302)

    cleared = []

    for cache, label in [
        (_trending_cache, "trending"),
        (_news_cache,     "news"),
        (_toprated_cache, "top_rated"),
    ]:
        cache["data"] = None
        cache["ts"]   = 0.0
        cleared.append(label)

    _cinema_cache["now_playing"] = None
    _cinema_cache["upcoming"]    = None
    _cinema_cache["ts"]          = 0.0
    cleared.append("cinema")

    _strips_cache.clear()
    cleared.append("strips")

    return {"status": "ok", "cleared": cleared}


@app.get("/persona/{person_id}", response_class=HTMLResponse)
def persona_detail(request: Request, person_id: int):
    detail = get_person_detail(person_id)
    if not detail:
        return RedirectResponse(url="/", status_code=302)

    # Blocco persone adult (Lisa Ann, ecc.) — TMDb espone il flag direttamente
    if detail.get("adult") is True:
        raise HTTPException(status_code=404, detail="Pagina non trovata")

    # Filtra anche i credits della persona dai film/serie adult
    # (alcune persone non-adult possono apparire occasionalmente in film adult)
    try:
        from core.recommendation_api import _is_adult_content
        for key in ("movies", "tv", "credits", "filmography"):
            if isinstance(detail.get(key), list):
                detail[key] = [c for c in detail[key] if not _is_adult_content(c)]
    except Exception as e:
        # Filtro adult opzionale: se _is_adult_content rompe, mostriamo
        # comunque la pagina (TMDb già flagga le persone adult col blocco sopra).
        log.warning("persona_detail: filtro credits adult fallito su person_id=%s: %s", person_id, e)

    return templates.TemplateResponse(
        request=request,
        name="persona.html",
        context={
            "request": request,
            "detail": detail,
            # PR-3 (01/06/2026): /persona/{id} è una pagina utility (filmografia
            # da TMDb, niente contenuto editoriale nostro). Indicizzata in massa
            # da Google portava traffico inutile su nomi di attori (es. "rachel
            # mcadams" 1.182 impr, 2 click). NOINDEX, follow per chiudere il leak.
            "meta_robots": "noindex, follow",
        },
    )


# ── Mappa nomi generi TMDb (it-IT) → slug accettati da /scopri ───────────
# Usata in film_detail/serie_detail per rendere CLICCABILI i chip generi nella
# scheda (linkano a /scopri filtrato per genere). I generi TMDb senza match
# qui dentro restano <span> non-cliccabili (niente dead click, ma info preservata).
# Slug validi /scopri (vedi scopri.html riga 62): azione, thriller, horror,
# commedia, dramma, fantascienza, romantico, animazione, crimine, documentario,
# mistero, western.
GENRE_TO_SCOPRI_SLUG = {
    # Film (TMDb /genre/movie/list?language=it-IT — 19 generi)
    "azione":          "azione",
    "avventura":       None,            # no slug /scopri corrispondente
    "animazione":      "animazione",
    "commedia":        "commedia",
    "crime":           "crimine",       # TMDb-it restituisce "Crime"
    "crimine":         "crimine",       # safety net
    "documentario":    "documentario",
    "dramma":          "dramma",
    "famiglia":        None,
    "fantasy":         None,
    "fantascienza":    "fantascienza",
    "storia":          None,
    "horror":          "horror",
    "musica":          None,
    "mistero":         "mistero",
    "romance":         "romantico",     # TMDb-it restituisce "Romance"
    "romantico":       "romantico",     # safety net
    "thriller":        "thriller",
    "guerra":          None,
    "western":         "western",
    # Serie TV (TMDb /genre/tv/list?language=it-IT — 16 generi)
    # I nomi misti EN/IT sono come TMDb li restituisce in it-IT.
    "action & adventure": "azione",
    "sci-fi & fantasy":   "fantascienza",
    "kids":               "animazione",  # best-effort
    "soap":               None,
    "reality":            None,
    "news":               None,
    "talk":               None,
    "war & politics":     None,
}


def genre_to_scopri_slug(name: str) -> str | None:
    """Restituisce lo slug /scopri per un nome di genere TMDb, o None se non c'è match.
    Case-insensitive e tollerante a spazi: usato dai template detail per i chip."""
    if not name:
        return None
    return GENRE_TO_SCOPRI_SLUG.get(name.strip().lower())


# ── Titoli SEO dinamici per /scopri ──────────────────────────────────────
def _scopri_seo(tipo, genere, mood, piattaforma, anno, voto=""):
    parts = []
    if genere:   parts.append(genere.capitalize())
    if mood:     parts.append(f"mood {mood}")
    if piattaforma: parts.append(piattaforma.capitalize())
    if anno == "recenti": parts.append("recenti")
    elif anno == "classici": parts.append("classici")
    if voto == "7": parts.append("7+")
    elif voto == "8": parts.append("8+")

    tipo_label = "serie TV" if tipo == "serie" else "film"
    if parts:
        title = f"I migliori {tipo_label} {' · '.join(parts)} — CosaGuardo"
        desc  = f"Scopri i migliori {tipo_label} {' '.join(parts)} consigliati dall\'algoritmo di CosaGuardo."
    else:
        title = f"Scopri {tipo_label} — CosaGuardo"
        desc  = f"Esplora {tipo_label} consigliati in base al tuo gusto su CosaGuardo."
    return title, desc


@app.get("/migliori", response_class=HTMLResponse)
def best_hub(request: Request):
    """
    Hub /migliori — lista tutte le 60 categorie pilot raggruppate per piattaforma.
    SEO + UX: punto di ingresso unico per il blocco "/migliori-..." pages.
    """
    from core.recommendation_api import (
        iter_all_best_combos, BEST_GENRE_META, PLATFORM_SLUGS,
    )

    # Raggruppa per piattaforma → lista di {slug, tipo, genere, label}
    by_platform = {}
    for slug, tipo, genere, platform in iter_all_best_combos():
        if platform not in by_platform:
            _, name, _ = PLATFORM_SLUGS[platform]
            by_platform[platform] = {"name": name, "links": []}
        label = BEST_GENRE_META[genere]["label"]
        h_tipo = "serie TV" if tipo == "serie" else "film"
        by_platform[platform]["links"].append({
            "slug":  slug,
            "title": f"Migliori {h_tipo} {label}",
        })

    return templates.TemplateResponse(
        request=request,
        name="best_hub.html",
        context={
            "request":     request,
            "by_platform": by_platform,
            "seo_title":   "Le classifiche migliori per piattaforma | CosaGuardo",
            "seo_desc":    (
                "Le migliori liste film e serie TV per genere e piattaforma streaming. "
                "Thriller, commedie, drammatici, azione, fantasy, horror su Netflix, "
                "Prime Video, Disney+, Apple TV+ e Paramount+."
            ),
        },
    )


@app.get("/migliori-{slug}", response_class=HTMLResponse)
def best_page(request: Request, slug: str):
    """
    Pagina SEO "/migliori-{tipo}-{genere}-su-{platform}".
    Es: /migliori-film-thriller-su-netflix
        /migliori-serie-tv-comedy-su-prime-video

    Usa parse_best_slug per validare lo slug.
    """
    from core.recommendation_api import (
        parse_best_slug, get_best_content, get_best_meta,
        get_home_platforms, BEST_PILOT_GENRES, BEST_GENRE_META,
        build_best_slug,
    )

    parsed = parse_best_slug(slug)
    if not parsed:
        raise HTTPException(status_code=404, detail="Pagina non trovata")

    tipo, genere, platform = parsed["tipo"], parsed["genere"], parsed["platform"]
    meta  = get_best_meta(tipo, genere, platform)
    items = get_best_content(tipo, genere, platform, limit=30)

    # Logo piattaforma (riusa cache /home-platforms)
    try:
        for p in get_home_platforms():
            if p.get("slug") == platform:
                meta["platform_logo"] = p.get("logo_url", "")
                break
    except Exception as e:
        # Logo è cosmetico, non rompiamo la pagina /migliori-* per mancanza icona.
        log.debug("best_page: get_home_platforms fallita per %s: %s", platform, e)

    # Linking interno: altri generi sulla stessa piattaforma (5 generi diversi)
    related_genres = []
    for g in BEST_PILOT_GENRES:
        if g == genere:
            continue
        related_genres.append({
            "label": BEST_GENRE_META[g]["label"],
            "slug":  build_best_slug(tipo, g, platform),
        })

    # Linking interno: stesso genere su altre piattaforme
    related_platforms = []
    from core.recommendation_api import BEST_PILOT_PLATFORMS, PLATFORM_SLUGS
    for plat in BEST_PILOT_PLATFORMS:
        if plat == platform:
            continue
        _, plat_name, _ = PLATFORM_SLUGS[plat]
        related_platforms.append({
            "name": plat_name,
            "slug": build_best_slug(tipo, genere, plat),
        })

    return templates.TemplateResponse(
        request=request,
        name="best.html",
        context={
            "request":           request,
            "meta":              meta,
            "items":             items,
            "top5":              items[:5],
            "rest":              items[5:30],
            "related_genres":    related_genres,
            "related_platforms": related_platforms,
            "seo_title":         meta.get("seo_title", ""),
            "seo_desc":          meta.get("seo_desc",  ""),
        },
    )


@app.get("/piattaforma/{slug}", response_class=HTMLResponse)
def platform_page(
    request: Request,
    slug: str,
    tipo: str = "tutti",
    genere: str = "",
    mood: str = "",
    anno: str = "",
    voto: str = "",
    page: int = 1,
):
    """
    Pagina filtro per piattaforma streaming.
    URL pattern: /piattaforma/{slug} (es. /piattaforma/netflix)
    Query param: ?tipo=tutti|film|serie

    Usato anche dalle tile della striscia loghi nella home (cliccabili).
    """
    from core.recommendation_api import (
        PLATFORM_SLUGS, get_platform_meta, get_platform_content,
        get_scopri_results,
    )

    # 404 se slug sconosciuto
    if slug not in PLATFORM_SLUGS:
        raise HTTPException(status_code=404, detail="Piattaforma non trovata")

    meta = get_platform_meta(slug)
    provider_id = PLATFORM_SLUGS[slug][0]

    # Filtri opzionali: gli stessi di /scopri, MENO "piattaforma" (già fissa
    # dall'URL). Con un filtro attivo Film e Serie restano sempre separati:
    # niente "Tutti" misto. Se l'utente filtra stando su "Tutti", si ripiega su Film.
    has_filters = any([genere, mood, anno, voto])
    if has_filters:
        eff_tipo = "serie" if tipo == "serie" else "film"
    else:
        eff_tipo = tipo if tipo in ("tutti", "film", "serie") else "tutti"

    items = []
    is_fallback = False
    has_next = has_prev = False

    if has_filters:
        # ── Modalità filtrata ──
        # Riuso il motore di /scopri passando provider_id diretto (slug corretto
        # da PLATFORM_SLUGS). Adatto poi la forma item allo schema di platform.html.
        data = get_scopri_results(
            tipo=eff_tipo, genere=genere, mood=mood,
            anno=anno, voto=voto, page=page, provider_id=provider_id,
        )
        items = [
            {**it,
             "rating": it.get("vote_average", 0),
             "year":   (it.get("release_date", "") or "")[:4]}
            for it in data["results"]
        ]
        has_next = (page * 20) < data["total"]
        has_prev = page > 1
    else:
        # ── Modalità default (nessun filtro): top popolari per tipo, con fallback ──
        # get_platform_content restituisce (items, is_fallback). Se TMDb ha pochi
        # dati per la piattaforma, is_fallback=True e gli items sono "popolari in IT".
        if eff_tipo in ("tutti", "film"):
            m_items, m_fb = get_platform_content(slug, content_type="movie", limit=60)
            items.extend(m_items)
            is_fallback = is_fallback or m_fb
        if eff_tipo in ("tutti", "serie"):
            s_items, s_fb = get_platform_content(slug, content_type="tv", limit=60)
            items.extend(s_items)
            is_fallback = is_fallback or s_fb

        # "tutti": interleaving alternato (1 film, 1 serie...) per varietà visiva
        if eff_tipo == "tutti":
            movies = [i for i in items if i.get("content_type") == "movie"]
            series = [i for i in items if i.get("content_type") == "tv"]
            merged = []
            for i in range(max(len(movies), len(series))):
                if i < len(movies): merged.append(movies[i])
                if i < len(series): merged.append(series[i])
            items = merged[:60]

    # SEO meta
    seo_title = f"Cosa vedere su {meta['name']} | CosaGuardo"
    seo_desc  = (
        f"I migliori film e serie TV su {meta['name']} oggi in Italia. "
        f"Ordinati per popolarità — scopri cosa guardare stasera."
    )

    # Linking interno alle pagine "/migliori-..." per questa piattaforma
    # (solo se la piattaforma è tra le 5 pilot — Netflix, Prime, Disney+, Apple, Paramount)
    related_best = []
    try:
        from core.recommendation_api import (
            BEST_PILOT_PLATFORMS, BEST_PILOT_GENRES, BEST_GENRE_META,
            build_best_slug,
        )
        if slug in BEST_PILOT_PLATFORMS:
            for g in BEST_PILOT_GENRES:
                label = BEST_GENRE_META[g]["label"]
                # Mostriamo entrambi tipi (film + serie) per ogni genere
                related_best.append({
                    "title": f"Migliori film {label}",
                    "slug":  build_best_slug("film", g, slug),
                })
                related_best.append({
                    "title": f"Migliori serie TV {label}",
                    "slug":  build_best_slug("serie", g, slug),
                })
    except (ImportError, KeyError, AttributeError) as e:
        # Modulo non installato o BEST_GENRE_META[g] mancante:
        # related_best resta vuoto, la pagina funziona comunque.
        log.warning("platform_page: related_best fallback per slug=%s: %s", slug, e)

    # SEO:
    # - /piattaforma/{slug} PULITA (tipo='tutti', nessun filtro, pagina 1) = INDEX
    # - qualsiasi stato filtrato, ?tipo=film/serie, o page>1 = NOINDEX, follow
    #   + canonical verso la versione pulita.
    #   Sono filtri/sub-versioni di UNA pagina canonical, non pagine indipendenti:
    #   indicizzarle drenerebbe crawl budget (coerente con PR-1/PR-2).
    is_clean = (eff_tipo == "tutti") and (not has_filters) and (page == 1)
    meta_robots = "index, follow" if is_clean else "noindex, follow"
    canonical_url = f"https://cosaguardo.com/piattaforma/{slug}"

    return templates.TemplateResponse(
        request=request,
        name="platform.html",
        context={
            "request":      request,
            "meta":         meta,
            "items":        items,
            "tipo":         eff_tipo,
            "has_filters":  has_filters,
            "genere":       genere,
            "mood":         mood,
            "anno":         anno,
            "voto":         voto,
            "page":         page,
            "has_next":     has_next,
            "has_prev":     has_prev,
            "is_fallback":  is_fallback,
            "related_best": related_best,
            "seo_title":    seo_title,
            "seo_desc":     seo_desc,
            "meta_robots":  meta_robots,
            "canonical_url": canonical_url,
        },
    )


@app.get("/scopri", response_class=HTMLResponse)
def scopri(
    request: Request,
    tipo:        str = "film",
    genere:      str = "",
    mood:        str = "",
    piattaforma: str = "",
    anno:        str = "",
    voto:        str = "",
    page:        int = 1,
    da:          str = "",
    decennio:    str = "",
    persona:     str = "",
    paese:       str = "",
):
    has_filters = any([genere, mood, piattaforma, anno, voto, decennio, persona, paese])

    # ⚠️ Chi arriva da /cerca-libero ha scritto una frase e si e' visto
    # ricaricare una pagina di filtri: senza una conferma non sa se e' stato
    # capito. La frase la costruisce descrivi() dai soli filtri che sono gia'
    # arrivati qui dentro, piu' il nome di persona COME TMDb LO HA RISOLTO:
    # nessun testo scritto dall'utente, e nessun testo prodotto dall'AI, puo'
    # finire in pagina per questa via.
    frase_prompt = ""
    nota_prompt = ""

    if has_filters:
        # Modalità filtrata — griglia paginata
        data = get_scopri_results(
            tipo=tipo, genere=genere, mood=mood,
            piattaforma=piattaforma, anno=anno, voto=voto, page=page,
            decennio=decennio, persona=persona, paese=paese,
        )
        strips = []
        results = data["results"]
        has_next = (page * 20) < data["total"]
        has_prev = page > 1

        if da == "prompt":
            frase_prompt = descrivi({
                "tipo": tipo, "genere": genere, "mood": mood,
                "piattaforma": piattaforma, "anno": anno, "decennio": decennio,
                "voto": voto, "paese": paese,
                "persona": data.get("persona", ""), "titoli": [],
            })

            note = []
            # Un nome chiesto e non trovato: va detto, altrimenti la persona
            # crede di aver filtrato per quell'attore e sta guardando altro.
            if persona and not data.get("persona"):
                note.append("Non ho trovato nessun attore o regista di nome «%s», "
                            "quindi ho cercato senza quel filtro." % persona[:40])
            # Serie + persona: /discover/tv non sa filtrare per persona, si
            # passa dai crediti e gli altri filtri cadono. Vedi
            # _risultati_persona_tv in core/recommendation_api.py.
            if data.get("solo_persona"):
                note.append("Sulle serie posso filtrare per persona oppure per "
                            "genere e piattaforma, non per entrambi: qui ho tenuto la persona.")
            # "Classici" resta un secchio grosso: lo si dichiara solo quando
            # e' davvero quello il filtro usato, non quando c'e' un decennio.
            if anno == "classici" and not decennio:
                note.append("Per ora «classici» vuol dire tutto quello che è uscito "
                            "prima del 2001: per un decennio preciso scrivi «anni 90».")
            nota_prompt = " ".join(note)
    else:
        # Modalità home — strip per genere (cached)
        strips  = get_strips_cached(tipo=tipo)
        results = []
        has_next = has_prev = False

    seo_title, seo_desc = _scopri_seo(tipo, genere, mood, piattaforma, anno, voto)

    # SEO meta robots:
    # - /scopri senza filtri = hub editoriale, INDEX (= entry point del browse)
    # - /scopri con qualsiasi filtro o pagina >1 = NOINDEX
    #   Ragione: combinazioni filtri = teorica esplosione URL (30 generi * 10 mood *
    #   10 piattaforme * 3 anni * 3 voti * 2 tipi * N pagine = migliaia di URL),
    #   tutti con contenuto sovrapponibile a /dove-vedere/, /piattaforma/*, ecc.
    #   Indicizzarle confonderebbe Google e drenerebbe crawl budget.
    if has_filters or page > 1:
        meta_robots = "noindex, follow"
    else:
        meta_robots = "index, follow"

    return templates.TemplateResponse(
        request=request,
        name="scopri.html",
        context={
            "request":     request,
            "strips":      strips,
            "results":     results,
            "has_next":    has_next,
            "has_prev":    has_prev,
            "page":        page,
            "has_filters": has_filters,
            "tipo":        tipo,
            "genere":      genere,
            "mood":        mood,
            "piattaforma": piattaforma,
            "anno":        anno,
            "voto":        voto,
            "frase_prompt": frase_prompt,
            "nota_prompt":  nota_prompt,
            "decennio":     decennio,
            "persona":      persona,
            "paese":        paese,
            "seo_title":   seo_title,
            "seo_desc":    seo_desc,
            "meta_robots": meta_robots,
        },
    )


@app.get("/scopri/json", response_class=JSONResponse)
def scopri_json(
    tipo: str = "film", genere: str = "", mood: str = "",
    piattaforma: str = "", anno: str = "", voto: str = "", page: int = 1,
):
    """AJAX endpoint per caricamento pagine successive."""
    return get_scopri_results(
        tipo=tipo, genere=genere, mood=mood,
        piattaforma=piattaforma, anno=anno, voto=voto, page=page
    )


# ── Ricerca a prompt libero ───────────────────────────────────────────────
# La persona scrive in italiano quello che vuole vedere; qui il testo viene
# tradotto nei filtri che il motore sa gia' consumare e poi si INSTRADA verso
# le pagine che gia' esistono (/scopri per i filtri, /recommend per i titoli
# di riferimento). Nessuna pagina di risultati nuova: /scopri e /recommend
# hanno gia' cache, griglia, pulsanti raccolta e tracciamento, e migliorando
# loro migliora anche questa.
#
# ⚠️ NELL'URL DI DESTINAZIONE VIAGGIANO SOLO VALORI DEL VOCABOLARIO CHIUSO
# (genere, mood, piattaforma, anno, voto) piu' i titoli che TMDb ha
# riconosciuto. Il testo grezzo scritto dall'utente non finisce mai in un
# redirect ne' in pagina: e' la ragione per cui un tentativo di iniezione
# non ha nessuna superficie su cui atterrare.

def _pl_primo_titolo(elenco) -> str:
    """Primo titolo utile da una lista di risultati di ricerca TMDb."""
    if not isinstance(elenco, list) or not elenco:
        return ""
    primo = elenco[0]
    if isinstance(primo, dict):
        for k in ("title", "name", "display_title", "original_title"):
            v = primo.get(k)
            if isinstance(v, str) and v.strip():
                return v.strip()
    elif isinstance(primo, str):
        return primo.strip()
    return ""


def _pl_appaiati(chiesto: str, trovato: str) -> bool:
    """
    Il titolo che TMDb ha restituito e' davvero quello che e' stato scritto?

    ⚠️ SERVE PERCHE' TMDb RISPONDE QUASI SEMPRE QUALCOSA. Cercando "film
    italiani" restituisce "Italiani brava gente": prendendolo per buono il
    sito risponderebbe con i film simili a QUELLO, con l'aria di aver capito.
    Un risultato sbagliato detto con sicurezza e' peggio di un rifiuto.

    Regola: uno dei due deve contenere l'altro, a punteggiatura e accenti
    ignorati. "Il Signore degli Anelli" accetta "Il Signore degli Anelli -
    La Compagnia dell'Anello"; "film italiani" non accetta niente.
    """
    # ⚠️ `re` NON e' importato a livello di modulo in questo file (solo
    # dentro singole funzioni, e con alias). Senza questa riga qui dentro
    # sarebbe NameError — e siccome il chiamante lo cattura, la ricerca per
    # titolo nudo si romperebbe in silenzio.
    import re
    import unicodedata as _u

    def _piatto(x: str) -> str:
        x = _u.normalize("NFKD", (x or "").lower()).encode("ascii", "ignore").decode("ascii")
        x = re.sub(r"[^a-z0-9]+", " ", x)
        return re.sub(r"\s+", " ", x).strip()

    a, b = _piatto(chiesto), _piatto(trovato)
    if len(a) < 2 or len(b) < 2:
        return False
    return a in b or b in a


def _pl_risolvi_come_titolo(testo: str, tipo: str) -> str:
    """
    Testo breve senza agganci nel vocabolario: puo' essere un titolo scritto
    nudo ("Breaking Bad"). Lo decide TMDb, non noi. Torna "" se non esiste:
    e' questo che tiene fuori "che tempo fa domani" senza una lista di
    argomenti vietati da mantenere a mano.
    """
    try:
        candidati = []
        if tipo == "serie":
            candidati = search_tv_series(testo, limit=3) or []
        else:
            candidati = (search_movies_fast(testo, limit=3) or [])
            if not candidati:
                candidati = search_tv_series(testo, limit=3) or []
        # Si guardano i primi tre, non solo il primo: il titolo giusto a
        # volte e' secondo, e la verifica qui sotto scarta gli altri.
        for c in (candidati if isinstance(candidati, list) else []):
            nome = _pl_primo_titolo([c])
            if nome and _pl_appaiati(testo, nome):
                return nome
        return ""
    except Exception as e:
        log.debug("cerca_libero: ricerca titolo '%s' fallita: %s", testo[:40], e)
        return ""


def _pl_interpreta_con_cache(testo: str) -> dict | None:
    """
    Strato 2 con una cache davanti, per chiave = testo normalizzato.
    ⚠️ Senza cache il costo cresce insieme al successo della funzione: la
    stessa frase ("qualcosa di bello da vedere") la scrivono in tanti.
    """
    import hashlib as _hl
    chiave = "pl-ai-v1-" + _hl.md5(testo.lower().encode("utf-8")).hexdigest()
    try:
        salvato = get_search_cache(chiave)
    except Exception:
        salvato = None
    if isinstance(salvato, dict) and salvato.get("pl"):
        return valida_estratto(salvato["pl"], fonte="ai")

    dati = interpreta_con_ai(testo)
    if dati is None:
        return None
    try:
        save_search_cache(chiave, {"pl": dati})
    except Exception as e:
        log.debug("cerca_libero: cache AI non salvata: %s", e)
    return dati


@app.get("/cerca-libero", response_class=HTMLResponse)
def cerca_libero(request: Request, q: str = ""):
    contesto = {
        "request": request,
        "q": q,
        "capito": "",
        "errore": "",
        "esempi": [
            "una serie thriller recente su Netflix",
            "qualcosa che mi faccia ridere, niente di impegnativo",
            "film simili a Interstellar",
            "un capolavoro degli anni 90 da recuperare",
            "serie poliziesche su Prime Video",
            "film da paura per stasera",
        ],
    }

    testo = (q or "").strip()
    if not testo:
        return templates.TemplateResponse(
            request=request, name="cerca_libero.html", context=contesto
        )

    # Lo strato 2 costa: il freno per IP vale solo quando si arriva a chiamarlo.
    dati = interpreta(testo)

    if not dati["capito"] and dati["prova_come_titolo"]:
        trovato = _pl_risolvi_come_titolo(testo, dati["tipo"])
        if trovato:
            dati["titoli"] = [trovato]
            dati["capito"] = True
            dati["fuori_tema"] = False

    # ⚠️ Titoli introdotti da un marcatore debole ("un film sui pirati COME
    # Hook"): "come" da solo non basta a dire che segue un titolo, quindi
    # decide TMDb. Se il titolo esiste diventa un riferimento vero, se non
    # esiste si lascia perdere senza rifiutare il resto della richiesta.
    if dati.get("titoli_forse") and not dati["titoli"]:
        confermati = []
        for candidato in dati["titoli_forse"][:3]:
            trovato = _pl_risolvi_come_titolo(candidato, dati["tipo"])
            if trovato:
                confermati.append(trovato)
        if confermati:
            dati["titoli"] = confermati
            dati["capito"] = True
            dati["fuori_tema"] = False

    if not dati["capito"]:
        # Strato 2: solo per le frasi che il vocabolario non ha agganciato.
        if not _rate_limited(_real_client_ip(request)):
            con_ai = _pl_interpreta_con_cache(testo)
            if con_ai and con_ai["capito"]:
                dati = con_ai
            else:
                # Si distingue "l'AI non ha risposto" da "l'AI ha risposto
                # che e' fuori tema": sono due guasti diversi e senza questa
                # riga hanno lo stesso identico sintomo.
                log.info("prompt_libero_ai: strato 2 senza esito (%s) per: %s",
                         "nessuna risposta" if con_ai is None else "fuori tema o vuoto",
                         testo[:80])
        else:
            log.info("prompt_libero_ai: strato 2 saltato, freno per IP attivo")

    if not dati["capito"]:
        contesto["errore"] = (
            "Non sono riuscito a capire che film o serie cerchi. "
            "Qui rispondo solo di film e serie TV: prova a dirmi un genere, "
            "una piattaforma, oppure un titolo che ti è piaciuto."
        )
        return templates.TemplateResponse(
            request=request, name="cerca_libero.html", context=contesto, status_code=200
        )

    contesto["capito"] = descrivi(dati)

    from urllib.parse import urlencode as _pl_urlencode

    if dati["titoli"]:
        parametri = {"content_type": "tv" if dati["tipo"] == "serie" else "movie"}
        for i, titolo in enumerate(dati["titoli"][:6], start=1):
            parametri["movie%d" % i] = titolo
        destinazione = "/recommend?" + _pl_urlencode(parametri)
    else:
        parametri = {"tipo": dati["tipo"] or "film"}
        for campo in ("genere", "mood", "piattaforma", "anno", "decennio", "voto", "paese"):
            if dati.get(campo):
                parametri[campo] = dati[campo]
        # Un solo nome: il motore filtra per una persona alla volta, e
        # prometterne due darebbe un insieme quasi sempre vuoto.
        if dati.get("persone"):
            parametri["persona"] = dati["persone"][0]
        # da=prompt fa comparire su /scopri la riga "ho capito questo".
        parametri["da"] = "prompt"
        destinazione = "/scopri?" + _pl_urlencode(parametri)

    log.info(
        "cerca_libero: fonte=%s tipo=%s genere=%s mood=%s piatt=%s anno=%s voto=%s titoli=%d persone=%d",
        dati["fonte"], dati["tipo"], dati["genere"], dati["mood"],
        dati["piattaforma"], dati["anno"], dati["voto"],
        len(dati["titoli"]), len(dati["persone"]),
    )
    return RedirectResponse(url=destinazione, status_code=303)


@app.post("/cerca-libero")
def cerca_libero_post(request: Request, q: str = Form("")):
    """PRG: il form posta, si riparte da una GET condivisibile e ricaricabile."""
    from urllib.parse import urlencode as _pl_urlencode
    return RedirectResponse(
        url="/cerca-libero?" + _pl_urlencode({"q": (q or "").strip()[:300]}),
        status_code=303,
    )


# ── Admin ─────────────────────────────────────────────────────────────────
ADMIN_PASSWORD = os.environ.get("ADMIN_PASSWORD", "")


def _check_admin(request: Request) -> bool:
    """Verifica sessione admin."""
    return request.session.get("is_admin") is True


@app.get("/admin/run-alerts")
def admin_run_alerts(request: Request):
    """Esegue SUBITO il controllo arrivi + notifiche (per test). Solo admin."""
    if not _check_admin(request):
        raise HTTPException(status_code=403, detail="non autorizzato")
    return check_and_notify_alerts()


@app.get("/admin/utm-stats", response_class=JSONResponse)
def admin_utm_stats(request: Request, giorni: int = 30, sorgente: str = ""):
    """Arrivi per campagna, giorno per giorno. Solo admin.

    Questo e' il numero che NON dipende dal consenso ai cookie: va confrontato
    con i landing page view di Meta, non con le sessioni di GA4.
    """
    if not _check_admin(request):
        raise HTTPException(status_code=403, detail="non autorizzato")

    giorni = max(1, min(int(giorni or 30), 365))
    try:
        from zoneinfo import ZoneInfo
        from datetime import datetime as _dt, timedelta as _td
        da = (_dt.now(ZoneInfo("Europe/Rome")) - _td(days=giorni - 1)).strftime("%Y-%m-%d")
    except Exception:
        from datetime import datetime as _dt, timedelta as _td
        da = (_dt.utcnow() - _td(days=giorni - 1)).strftime("%Y-%m-%d")

    sql = ("SELECT giorno, sorgente, mezzo, campagna, contenuto, arrivi "
           "FROM utm_arrivi WHERE giorno >= ?")
    par = [da]
    if sorgente:
        sql += " AND sorgente = ?"
        par.append(_utm_pulisci(sorgente))
    sql += " ORDER BY giorno DESC, arrivi DESC"

    righe = []
    try:
        conn = _utm_db()
        try:
            conn.execute(_UTM_DDL)
            for r in conn.execute(sql, par).fetchall():
                righe.append({"giorno": r[0], "sorgente": r[1], "mezzo": r[2],
                              "campagna": r[3], "contenuto": r[4], "arrivi": r[5]})
        finally:
            conn.close()
    except Exception as e:
        log.exception("admin_utm_stats: %s", e)
        return {"errore": str(e)}

    # Totali per sorgente/mezzo e per giorno, che e' quello che si guarda.
    per_fonte: dict = {}
    per_giorno: dict = {}
    for r in righe:
        k = f"{r['sorgente']} / {r['mezzo']}"
        per_fonte[k] = per_fonte.get(k, 0) + r["arrivi"]
        per_giorno[r["giorno"]] = per_giorno.get(r["giorno"], 0) + r["arrivi"]

    with _utm_lock:
        in_attesa = sum(_utm_buffer.values())

    return {
        "da": da,
        "giorni": giorni,
        "totale": sum(r["arrivi"] for r in righe),
        # ⚠️ Conteggi non ancora scritti su disco: senza questa riga un
        # controllo fatto subito dopo un clic sembrerebbe dire che non e'
        # arrivato niente.
        "in_attesa_di_scrittura": in_attesa,
        "per_fonte": dict(sorted(per_fonte.items(), key=lambda x: -x[1])),
        "per_giorno": dict(sorted(per_giorno.items(), reverse=True)),
        "righe": righe,
    }


@app.get("/admin", response_class=HTMLResponse)
def admin_login_page(request: Request):
    if _check_admin(request):
        return RedirectResponse(url="/admin/home", status_code=302)
    return templates.TemplateResponse(
        request=request, name="admin_login.html",
        context={"request": request, "error": ""}
    )


@app.post("/admin", response_class=HTMLResponse)
def admin_login_submit(request: Request, password: str = Form(...)):
    if ADMIN_PASSWORD and password == ADMIN_PASSWORD:
        request.session["is_admin"] = True
        return RedirectResponse(url="/admin/home", status_code=303)
    return templates.TemplateResponse(
        request=request, name="admin_login.html",
        context={"request": request, "error": "Password errata."}
    )


@app.get("/admin/home", response_class=HTMLResponse)
def admin_home(request: Request):
    """
    Landing admin con menu navigazione, widget status sistema (link a
    UptimeRobot status page) e mini-stats colpo d'occhio.

    Vivere QUI invece che /admin/utenti come prima: separation of concerns.
    /admin/utenti resta dedicata alla lista utenti (più pesante, carica
    tutta la tabella). /admin/home è leggera e funge da hub di navigazione.
    """
    if not _check_admin(request):
        return RedirectResponse(url="/admin", status_code=302)

    stats = get_admin_stats()

    # Alert pending: solo il numero, niente lista (la lista sta in /admin/streaming-alerts)
    try:
        alerts_stats = streaming_alerts_stats()
        alerts_pending = alerts_stats.get("pending", 0)
    except Exception as e:
        log.warning("admin_home: streaming_alerts_stats failed: %s", e)
        alerts_pending = 0

    # Stesso schema di alerts_pending: solo il numero, la lista sta in
    # /admin/sport. In un try perche' una pagina di navigazione non deve
    # cadere se il YAML dello sport ha un problema.
    try:
        sport_scadute = len([c for c in _sport_eta_dati() if c["scaduta"]])
    except Exception as e:
        log.warning("admin_home: eta dati sport non calcolata: %s", e)
        sport_scadute = 0

    return templates.TemplateResponse(
        request=request, name="admin_home.html",
        context={
            "request": request,
            "stats": stats,
            "alerts_pending": alerts_pending,
            "sport_scadute": sport_scadute,
        },
    )


@app.get("/admin/utenti", response_class=HTMLResponse)
def admin_utenti(request: Request):
    if not _check_admin(request):
        return RedirectResponse(url="/admin", status_code=302)
    stats = get_admin_stats()
    return templates.TemplateResponse(
        request=request, name="admin_utenti.html",
        context={"request": request, "stats": stats}
    )


# Giorni in italiano: datetime.strftime("%A") segue il locale del server, che
# su Render e' inglese. Mappa esplicita per non dipendere dalla configurazione.
_GIORNI_IT = ("lunedì", "martedì", "mercoledì", "giovedì",
              "venerdì", "sabato", "domenica")

# Campi esportati, nell'ordine. (chiave nel dict utente, intestazione CSV)
_EXPORT_COLONNE = [
    ("id",                "id"),
    ("email",             "email"),
    ("first_name",        "nome"),
    ("last_name",         "cognome"),
    ("created_at",        "registrato_il"),
    ("signup_source",     "origine"),
    ("last_seen",         "ultimo_accesso"),
    ("active_days_total", "giorni_attivi"),
    ("active_days_30d",   "giorni_attivi_30gg"),
    ("n_searches",        "ricerche"),
    ("n_liked",           "preferiti"),
    ("n_seen",            "visti"),
    ("content_pref",      "preferenza_contenuto"),
]


def _csv_safe(valore) -> str:
    """
    Neutralizza l'iniezione di formule in Excel.

    Un campo che inizia con = + - @ viene interpretato da Excel come formula,
    non come testo: un indirizzo tipo =cmd|... diventerebbe eseguibile
    all'apertura del file. Il carattere di tabulazione iniziale forza il
    testo senza sporcare il valore mostrato.
    """
    s = "" if valore is None else str(valore)
    return "\t" + s if s[:1] in ("=", "+", "-", "@") else s


def _riga_csv(campi) -> str:
    """Una riga CSV con separatore ; e virgolette raddoppiate."""
    fuori = []
    for c in campi:
        s = _csv_safe(c)
        if any(ch in s for ch in (';', '"', '\n', '\r')):
            s = '"' + s.replace('"', '""') + '"'
        fuori.append(s)
    return ";".join(fuori)


def _export_utenti_csv(solo_date: bool = False) -> str:
    """
    Costruisce il CSV dalla stessa sorgente della pagina (get_admin_stats),
    cosi' non ci sono query nuove ne' ipotesi sullo schema: quello che vedi
    nella tabella e' quello che esporti.

    solo_date=True esporta soltanto le date di registrazione, che bastano
    all'analisi per giorno della settimana e non mettono in giro un file
    con gli indirizzi di tutti gli iscritti.
    """
    utenti = (get_admin_stats() or {}).get("users", []) or []

    if solo_date:
        # L'origine non identifica nessuno, quindi sta bene anche nell'export
        # ridotto: serve proprio a capire quale canale porta registrazioni.
        colonne = [("created_at", "registrato_il"), ("signup_source", "origine")]
    else:
        colonne = _EXPORT_COLONNE

    righe = [_riga_csv([h for _, h in colonne] + ["giorno_settimana"])]
    for u in utenti:
        valori = [u.get(k) for k, _ in colonne]
        # Colonna calcolata: e' esattamente il taglio per cui serve l'export,
        # meglio darla pronta che farla ricostruire a mano in Excel.
        giorno = ""
        grezza = (u.get("created_at") or "")[:10]
        try:
            d = datetime.strptime(grezza, "%Y-%m-%d")
            giorno = _GIORNI_IT[d.weekday()]
        except (ValueError, TypeError):
            pass
        righe.append(_riga_csv(valori + [giorno]))
    return "\r\n".join(righe) + "\r\n"


@app.post("/admin/utenti/elimina/{user_id}")
def admin_utenti_elimina(request: Request, user_id: int):
    """
    Cancella un utente e tutte le sue righe collegate. Solo admin.

    POST e non GET di proposito: un link cliccabile per sbaglio, o precaricato
    dal browser, cancellerebbe un account senza che nessuno l'abbia chiesto.
    La conferma vera e' nel dialogo lato client, questa e' la rete di sicurezza.
    """
    if not _check_admin(request):
        raise HTTPException(status_code=403, detail="non autorizzato")

    # ⚠️ L'admin non deve poter cancellare se stesso restando poi loggato con
    # un user_id che non esiste piu': sessione incoerente e pagine che
    # esplodono in punti imprevedibili.
    if request.session.get("user_id") == user_id:
        return RedirectResponse(url="/admin/utenti?err=self", status_code=303)

    utente = get_user_by_id(user_id)
    if not utente:
        return RedirectResponse(url="/admin/utenti?err=notfound", status_code=303)

    try:
        eliminate = delete_user_completely(user_id)
        log.warning("admin: eliminato utente id=%s email=%s righe=%s",
                    user_id, utente["email"], eliminate)
    except Exception as e:
        log.exception("admin: eliminazione utente %s fallita: %s", user_id, e)
        return RedirectResponse(url="/admin/utenti?err=fail", status_code=303)

    return RedirectResponse(url="/admin/utenti?ok=deleted", status_code=303)


@app.get("/admin/utenti/export")
def admin_utenti_export(request: Request, campi: str = "completo"):
    """
    Scarica la lista utenti in CSV. Solo admin.

    campi=completo (default) | date
    """
    if not _check_admin(request):
        return RedirectResponse(url="/admin", status_code=302)

    solo_date = (campi == "date")
    try:
        corpo = _export_utenti_csv(solo_date=solo_date)
    except Exception as e:
        log.exception("admin_utenti_export fallita: %s", e)
        raise HTTPException(status_code=500, detail="export non riuscita")

    oggi = datetime.now().date().isoformat()
    nome = f"cosaguardo_utenti_{'date_' if solo_date else ''}{oggi}.csv"

    # Il BOM serve a Excel in italiano: senza, le lettere accentate escono
    # sbagliate e il file si apre tutto incolonnato nella colonna A.
    return _PlainTextResponse(
        content="\ufeff" + corpo,
        media_type="text/csv; charset=utf-8",
        headers={
            "Content-Disposition": f'attachment; filename="{nome}"',
            "Cache-Control": "no-store",
        },
    )


@app.get("/admin/streaming-alerts", response_class=HTMLResponse)
def admin_streaming_alerts(request: Request):
    """
    Pagina admin con la lista delle email raccolte tramite il form
    "Avvisami quando arriva in streaming". Include stats aggregate e
    top titoli più richiesti per capire dove c'è domanda.
    Limite default 200 entry più recenti; per export massivo aggiungere
    in futuro un /admin/streaming-alerts.csv.
    """
    if not _check_admin(request):
        return RedirectResponse(url="/admin", status_code=302)

    alerts = list_streaming_alerts(limit=200, offset=0)
    stats  = streaming_alerts_stats()
    top    = top_requested_titles(limit=10)
    return templates.TemplateResponse(
        request=request, name="admin_streaming_alerts.html",
        context={
            "request": request,
            "alerts":  alerts,
            "stats":   stats,
            "top":     top,
        }
    )


@app.get("/admin/sport", response_class=HTMLResponse)
def admin_sport(request: Request):
    """Stato di freschezza dei dati sportivi.

    Risponde a una domanda sola: quali competizioni vanno ricontrollate. Il
    campo `verificato` del YAML c'era da sempre ma nessuno lo leggeva, quindi
    la regola dei 90 giorni esisteva solo sulla carta.

    ⚠️ Niente scrittura da qui. La fonte di verita' resta il file YAML nel
    repo: si ricontrollano i diritti, si aggiorna la data a mano, si fa un
    commit. Un pulsante "segna come verificato" sarebbe comodo e sbagliato —
    marcherebbe come controllato cio' che nessuno ha controllato, e il
    commit e' anche lo storico di chi ha guardato cosa e quando.
    """
    if not _check_admin(request):
        return RedirectResponse(url="/admin", status_code=302)

    voci = _sport_eta_dati()
    scadute = [c for c in voci if c["scaduta"]]
    # In scadenza = negli ultimi 30 giorni prima della soglia: serve a non
    # scoprire 20 pagine scadute tutte insieme.
    in_scadenza = [c for c in voci
                   if not c["scaduta"] and (c["giorni"] or 0) > SPORT_GIORNI_SOGLIA - 30]
    return templates.TemplateResponse(
        request=request, name="admin_sport.html",
        context={
            "request":     request,
            "voci":        voci,
            "scadute":     scadute,
            "in_scadenza": in_scadenza,
            "soglia":      SPORT_GIORNI_SOGLIA,
        }
    )


@app.get("/admin/partite/aggiorna", response_class=JSONResponse)
def admin_partite_aggiorna(request: Request):
    """Fa partire a comando l'aggiornamento del calendario, e racconta com'e' andato.

    ⚠️ Esiste per un motivo preciso: senza, il percorso automatico si
    proverebbe per la prima volta lunedi' alle 05:00, cioe' nell'unico
    momento in cui nessuno guarda. Se qualcosa non va — permessi di
    scrittura su /data, token non letto dall'ambiente del server, Telegram —
    lo si scoprirebbe dal fatto che la pagina non si e' aggiornata. Stesso
    motivo per cui esiste /telegram/prova.

    Chiama esattamente la funzione dello scheduler: provare qualcosa di
    simile non proverebbe niente.
    """
    if not _check_admin(request):
        return JSONResponse({"errore": "non autorizzato"}, status_code=403)

    inizio = _time.time()
    e = _partite_aggiorna("manuale")
    # Le partite complete non servono nella risposta e la renderebbero
    # illeggibile: qui interessa cosa e' cambiato e dove ha scritto.
    e = {k: v for k, v in e.items() if k != "partite"}
    e["aggiunte"] = [f"{p['inizio']} {p['casa']}–{p['ospite']}"
                     for p in e.get("aggiunte", [])]
    e["da_controllare"] = [f"{p['inizio']} {p['casa']}–{p['ospite']}"
                           for p in e.get("da_controllare", [])]
    e["durata_s"] = round(_time.time() - inizio, 1)
    e["righe_in_pagina"] = len(_partite_righe_unite())
    e["disco_persistente"] = _PARTITE_DISCO or "(PARTITE_PATH non impostata)"
    return JSONResponse(e)


@app.get("/admin/feedback-stats", response_class=HTMLResponse)
def admin_feedback_stats(request: Request):
    """
    Dashboard admin: aggregati del feedback sulla QUALITÀ delle liste di
    consigli (microform su results.html). NB metodologico: selection bias —
    rispondono i molto contenti e i molto delusi più dei medi → dati
    polarizzati. Non interpretare le medie sotto le 30 risposte.
    """
    if not _check_admin(request):
        return RedirectResponse(url="/admin", status_code=302)

    try:
        from app.db import get_recommendation_feedback_stats
        fb = get_recommendation_feedback_stats()
    except Exception as e:
        log.warning("admin_feedback_stats: get stats failed: %s", e)
        fb = {"total": 0, "avg_rating": None, "buckets": {},
              "distribution": {}, "complaint_counts": {}, "recent_comments": []}

    return templates.TemplateResponse(
        request=request, name="admin_feedback_stats.html",
        context={"request": request, "fb": fb}
    )


@app.post("/admin/logout")
def admin_logout(request: Request):
    request.session.pop("is_admin", None)
    return RedirectResponse(url="/admin", status_code=303)
# ──────────────────────────────────────────────────────────────────────────

