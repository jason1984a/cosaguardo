import os
import sqlite3
import json
from werkzeug.security import generate_password_hash, check_password_hash

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# Path del DB utenti — su Render è /data/cosaguardo.db (disco persistente),
# in locale è app/cosaguardo.db (default fallback).
# Su Render basta impostare DATABASE_PATH=/data/cosaguardo.db come env var.
DB_PATH = os.environ.get("DATABASE_PATH") or os.path.join(BASE_DIR, "cosaguardo.db")

# Crea la directory parent se non esiste (es. /data/ esiste già su Render
# ma in caso di path custom annidato lo creiamo).
_parent = os.path.dirname(DB_PATH)
if _parent and not os.path.exists(_parent):
    try:
        os.makedirs(_parent, exist_ok=True)
    except OSError:
        pass

def ensure_daily_recommendations_table():
    conn = get_connection()
    try:
        cursor = conn.cursor()

        cursor.execute("""
        CREATE TABLE IF NOT EXISTS daily_recommendations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            rec_date TEXT NOT NULL,
            title TEXT NOT NULL,
            content_type TEXT NOT NULL,
            reason TEXT,
            score REAL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        """)

        cursor.execute("PRAGMA table_info(daily_recommendations)")
        columns = [row[1] for row in cursor.fetchall()]

        if "poster_url" not in columns:
            cursor.execute("""
            ALTER TABLE daily_recommendations
            ADD COLUMN poster_url TEXT
            """)

        # ⚠️ Il motore restituisce gia' tmdb_id (normalize_movie_rec e
        # normalize_tv_rec lo includono), ma si perdeva qui: la tabella non
        # aveva la colonna e l'id veniva poi RICERCATO per titolo. Con nomi
        # brevi la ricerca prende il risultato piu' popolare: "Power"
        # apriva "Power Rangers", con la locandina giusta e la scheda
        # sbagliata. Salvarlo elimina la ricerca e l'errore.
        if "tmdb_id" not in columns:
            cursor.execute("""
            ALTER TABLE daily_recommendations
            ADD COLUMN tmdb_id INTEGER
            """)

        conn.commit()
    finally:
        conn.close()

def get_daily_recommendations(user_id, rec_date):
    ensure_daily_recommendations_table()

    conn = get_connection()
    try:
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()

        cursor.execute("""
        SELECT title, content_type, reason, score, poster_url, tmdb_id
        FROM daily_recommendations
        WHERE user_id = ? AND rec_date = ?
        ORDER BY id ASC
        """, (user_id, rec_date))

        rows = cursor.fetchall()
    finally:
        conn.close()
    return rows


def save_daily_recommendations(user_id, rec_date, recommendations):
    ensure_daily_recommendations_table()

    conn = get_connection()
    try:
        cursor = conn.cursor()

        cursor.execute("""
        DELETE FROM daily_recommendations
        WHERE user_id = ? AND rec_date = ?
        """, (user_id, rec_date))

        for rec in recommendations:
            cursor.execute("""
            INSERT INTO daily_recommendations (
                user_id,
                rec_date,
                title,
                content_type,
                reason,
                score,
                poster_url,
                tmdb_id
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                user_id,
                rec_date,
                rec.get("title", ""),
                rec.get("content_type", ""),
                rec.get("reason", ""),
                rec.get("score"),
                rec.get("poster_url", ""),
                rec.get("tmdb_id"),
            ))

        conn.commit()
    finally:
        conn.close()

def get_connection():
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    # WAL mode: permette letture concorrenti senza bloccare scritture.
    # Risolve i "database is locked" da shell esterne e durante operazioni admin.
    # Idempotente: SQLite memorizza il journal_mode nel file, basta settarlo una volta.
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")  # leggermente più veloce di FULL, sicuro su WAL
        conn.execute("PRAGMA busy_timeout=5000")    # se locked, attende fino a 5s prima di errore
    except Exception:
        pass  # se PRAGMA fallisce, continua col default — mai rompere la connessione
    return conn



def get_user_by_email(email: str):
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT * FROM users WHERE email = ?", (email,))
        user = cur.fetchone()
    finally:
        conn.close()
    return user


def get_user_by_id(user_id: int):
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT * FROM users WHERE id = ?", (user_id,))
        user = cur.fetchone()
    finally:
        conn.close()
    return user


def create_user(email: str, password: str,
                first_name: str = "", last_name: str = "", birth_date: str = "",
                onboarding_done: bool = True, signup_source: str = ""):
    """
    onboarding_done=False solo per gli account creati via Google: quel percorso
    non raccoglie consensi ne' data di nascita, quindi l'utente va fermato su
    /completa-profilo finche' non li fornisce. Il modulo /register li raccoglie
    contestualmente e resta a True.
    """
    password_hash = generate_password_hash(password)

    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            """INSERT INTO users (email, password_hash, first_name, last_name, birth_date,
                                  onboarding_done, signup_source)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (email, password_hash,
             first_name.strip() or None,
             last_name.strip() or None,
             birth_date.strip() or None,
             1 if onboarding_done else 0,
             (signup_source or "").strip()[:60] or None)
        )
        conn.commit()
        user_id = cur.lastrowid
    finally:
        conn.close()

    return user_id


# ═══════════════════════════════════════════════════════════════════════════
# Token API — come l'app nativa resta autenticata
#
# ⚠️ TOKEN OPACO IN TABELLA, NON JWT. Un JWT non si puo' revocare senza una
# lista di revoche, che e' esattamente il database che si voleva evitare. Qui
# cancellare la riga disconnette il dispositivo — e serve davvero, perche' la
# cancellazione dell'account deve invalidare ogni accesso, e perche' l'utente
# deve poter uscire da un telefono che non ha piu'.
#
# Il token non scade: un'app che chiede il login ogni trenta giorni e' un'app
# che si smette di usare. Si tiene traccia dell'ultimo uso, cosi' una pulizia
# periodica puo' togliere quelli abbandonati da oltre un anno.
# ═══════════════════════════════════════════════════════════════════════════

def init_api_tokens():
    """Crea la tabella dei token. Idempotente, chiamata da init_db()."""
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS api_tokens (
                token       TEXT PRIMARY KEY,
                user_id     INTEGER NOT NULL,
                dispositivo TEXT,
                created_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                last_used   TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        # Senza indice, revocare tutti i token di un utente scansionerebbe
        # l'intera tabella.
        cur.execute("CREATE INDEX IF NOT EXISTS idx_api_tokens_user ON api_tokens(user_id)")
        conn.commit()
    finally:
        conn.close()


def get_user_by_apple_id(apple_user_id: str):
    """L'utente collegato a questo identificativo Apple, o None."""
    if not apple_user_id:
        return None
    conn = get_connection()
    try:
        cur = conn.cursor()
        riga = cur.execute(
            "SELECT * FROM users WHERE apple_user_id = ?", (apple_user_id,)
        ).fetchone()
    except Exception:
        # Colonna non ancora creata su un'istanza non migrata: meglio None
        # che un errore che blocca l'accesso.
        return None
    finally:
        conn.close()
    return riga


def collega_apple_id(user_id: int, apple_user_id: str) -> None:
    """
    Associa un identificativo Apple a un account esistente.

    Serve quando qualcuno che si era registrato con l'email entra per la
    prima volta con Apple: senza il collegamento si creerebbe un secondo
    account con gli stessi dati.
    """
    if not user_id or not apple_user_id:
        return
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("UPDATE users SET apple_user_id = ? WHERE id = ?",
                    (apple_user_id, user_id))
        conn.commit()
    finally:
        conn.close()


def crea_api_token(user_id: int, dispositivo: str = "") -> str:
    """Genera un token nuovo per questo utente e lo restituisce."""
    import secrets
    token = secrets.token_urlsafe(48)
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            "INSERT INTO api_tokens (token, user_id, dispositivo) VALUES (?, ?, ?)",
            (token, user_id, (dispositivo or "")[:80])
        )
        conn.commit()
    finally:
        conn.close()
    return token


def utente_da_api_token(token: str):
    """
    L'utente a cui appartiene il token, o None.

    Aggiorna last_used a ogni chiamata: e' il dato che permette di ripulire i
    token abbandonati senza disconnettere chi usa l'app regolarmente.
    """
    if not token or len(token) < 20:
        return None
    conn = get_connection()
    try:
        cur = conn.cursor()
        riga = cur.execute(
            "SELECT user_id FROM api_tokens WHERE token = ?", (token,)
        ).fetchone()
        if not riga:
            return None
        uid = riga["user_id"] if hasattr(riga, "keys") else riga[0]
        cur.execute(
            "UPDATE api_tokens SET last_used = CURRENT_TIMESTAMP WHERE token = ?",
            (token,)
        )
        conn.commit()
    finally:
        conn.close()
    return get_user_by_id(uid)


def revoca_api_token(token: str) -> bool:
    """Disconnette un singolo dispositivo."""
    if not token:
        return False
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("DELETE FROM api_tokens WHERE token = ?", (token,))
        conn.commit()
        return cur.rowcount > 0
    finally:
        conn.close()


def revoca_token_utente(user_id: int) -> int:
    """Disconnette tutti i dispositivi di un utente."""
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("DELETE FROM api_tokens WHERE user_id = ?", (user_id,))
        conn.commit()
        return cur.rowcount
    finally:
        conn.close()


def needs_onboarding(user_id: int) -> bool:
    """
    True se l'utente deve ancora passare da /completa-profilo.

    Tollerante per costruzione: se la colonna non esiste ancora (istanza non
    migrata) o la query fallisce, restituisce False. Meglio non mostrare la
    pagina che bloccare tutti fuori dal sito per un errore di lettura.
    """
    if not user_id:
        return False
    conn = get_connection()
    try:
        cur = conn.cursor()
        row = cur.execute(
            "SELECT onboarding_done FROM users WHERE id = ?", (user_id,)
        ).fetchone()
        if row is None:
            return False
        valore = row[0] if not hasattr(row, "keys") else row["onboarding_done"]
        # NULL = riga creata prima della migrazione -> considerata completa
        return valore == 0
    except Exception:
        return False
    finally:
        conn.close()


def complete_onboarding(user_id: int, first_name: str = "", last_name: str = "",
                        birth_date: str = "") -> None:
    """Salva i dati mancanti e sblocca l'account."""
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            """UPDATE users
                  SET first_name      = COALESCE(NULLIF(?, ''), first_name),
                      last_name       = COALESCE(NULLIF(?, ''), last_name),
                      birth_date      = COALESCE(NULLIF(?, ''), birth_date),
                      onboarding_done = 1
                WHERE id = ?""",
            (first_name.strip(), last_name.strip(), birth_date.strip(), user_id)
        )
        conn.commit()
    finally:
        conn.close()


def delete_user_completely(user_id: int) -> dict:
    """
    Cancella un utente e TUTTE le sue righe collegate, in una transazione.

    Le tabelle non sono scritte a mano ma ricavate dallo schema: si cercano
    tutte quelle che hanno una colonna user_id. Cosi' una tabella aggiunta in
    futuro viene inclusa da sola, invece di lasciare righe orfane che nessuno
    si ricorda di ripulire — righe che continuerebbero a pesare sulle
    statistiche admin.

    Restituisce il conteggio delle righe rimosse per tabella, utile per sapere
    cosa e' stato toccato senza doverlo andare a verificare.

    ⚠️ Operazione irreversibile: non esiste cestino.
    """
    if not user_id:
        return {}

    conn = get_connection()
    eliminate = {}
    try:
        cur = conn.cursor()

        # Tutte le tabelle che hanno una colonna user_id
        tabelle = [r[0] for r in cur.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
        ).fetchall()]

        collegate = []
        for t in tabelle:
            if t == "users":
                continue
            try:
                cols = {r[1] for r in cur.execute(f"PRAGMA table_info({t})").fetchall()}
                if "user_id" in cols:
                    collegate.append(t)
            except Exception:
                continue

        # Transazione unica: o sparisce tutto o non sparisce niente. Senza,
        # un errore a meta' lascerebbe un utente cancellato con i suoi dati
        # ancora in giro, che e' lo scenario peggiore dei due.
        cur.execute("BEGIN")
        for t in collegate:
            cur.execute(f"DELETE FROM {t} WHERE user_id = ?", (user_id,))
            if cur.rowcount:
                eliminate[t] = cur.rowcount
        # ⚠️ api_tokens ha user_id, quindi la scoperta automatica delle
        # tabelle collegate la include gia': i token di un utente cancellato
        # spariscono con lui, e l'app su quel telefono si ritrova disconnessa.
        cur.execute("DELETE FROM users WHERE id = ?", (user_id,))
        eliminate["users"] = cur.rowcount
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    return eliminate


def verify_user(email: str, password: str):
    user = get_user_by_email(email)
    if not user:
        return None

    if not check_password_hash(user["password_hash"], password):
        return None

    return user

def record_user_activity(user_id: int):
    """
    Registra un 'giorno attivo' per l'utente loggato e aggiorna last_seen.
    Idempotente: INSERT OR IGNORE sulla PK (user_id, day) → al massimo 1 riga
    per utente per giorno. Usa date('now')/datetime('now') di SQLite (UTC),
    coerente con created_at. Non deve MAI far fallire una richiesta → silenzioso.
    """
    if not user_id:
        return
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS user_activity (
                user_id INTEGER NOT NULL,
                day     TEXT NOT NULL,
                PRIMARY KEY (user_id, day)
            )
        """)
        cur.execute(
            "INSERT OR IGNORE INTO user_activity (user_id, day) VALUES (?, date('now'))",
            (user_id,),
        )
        cur.execute("UPDATE users SET last_seen = datetime('now') WHERE id = ?", (user_id,))
        conn.commit()
    except Exception:
        pass
    finally:
        conn.close()

def init_db():
    conn = get_connection()
    try:
        cur = conn.cursor()

        cur.execute("""
            CREATE TABLE IF NOT EXISTS users (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                email TEXT NOT NULL UNIQUE,
                password_hash TEXT NOT NULL,
                first_name TEXT,
                last_name TEXT,
                birth_date TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)

        # Migrazione sicura — aggiunge colonne se non esistono già
        existing_cols = {row[1] for row in cur.execute("PRAGMA table_info(users)").fetchall()}
        # onboarding_done: 1 = l'utente ha dato i consensi (privacy, termini,
        # 16 anni). Chi si registra dal modulo li da' contestualmente ed e' gia'
        # a 1; chi entra con Google no, e viene mandato a /completa-profilo.
        # DEFAULT 1 non e' un refuso: serve a NON far ricomparire la pagina di
        # completamento ai 205 utenti gia' registrati col modulo, che i consensi
        # li avevano dati. Solo il percorso Google scrive esplicitamente 0.
        for col, typedef in [("first_name","TEXT"), ("last_name","TEXT"), ("birth_date","TEXT"),
                             ("last_seen","TIMESTAMP"), ("onboarding_done","INTEGER DEFAULT 1"),
                             ("signup_source","TEXT"),
                             # ⚠️ L'identificativo Apple e' l'UNICO dato stabile di
                             # Sign in with Apple: l'email puo' essere un indirizzo di
                             # inoltro privato, e cambia se l'utente revoca la
                             # condivisione. Senza questa colonna, chi rientra dopo
                             # una revoca si ritroverebbe un account nuovo.
                             ("apple_user_id","TEXT")]:
            if col not in existing_cols:
                cur.execute(f"ALTER TABLE users ADD COLUMN {col} {typedef}")

        # Registro "giorni attivi" per utente loggato: 1 riga per utente per
        # giorno (PK composta). Popola le colonne visite in /admin/utenti.
        # NB: non retroattivo, parte dai dati raccolti da ora in poi.
        cur.execute("""
            CREATE TABLE IF NOT EXISTS user_activity (
                user_id INTEGER NOT NULL,
                day     TEXT NOT NULL,
                PRIMARY KEY (user_id, day)
            )
        """)

        cur.execute("""
            CREATE TABLE IF NOT EXISTS searches (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL,
                seed_titles TEXT NOT NULL,
                content_type TEXT NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (user_id) REFERENCES users (id)
            )
        """)

        cur.execute("""
            CREATE TABLE IF NOT EXISTS daily_recommendations (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL,
                rec_date TEXT NOT NULL,
                title TEXT NOT NULL,
                content_type TEXT NOT NULL,
                reason TEXT,
                score REAL,
                poster_url TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)

        cur.execute("""
            CREATE TABLE IF NOT EXISTS user_feedback (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL,
                title TEXT NOT NULL,
                content_type TEXT NOT NULL,
                feedback_type TEXT NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(user_id, title, content_type)
            )
        """)

        cur.execute("""
            CREATE TABLE IF NOT EXISTS user_title_state (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL,
                title TEXT NOT NULL,
                content_type TEXT NOT NULL,
                seen INTEGER NOT NULL DEFAULT 0,
                preference TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(user_id, title, content_type)
            )
        """)

        # ⚠️ watchlist e' una TERZA dimensione, non un valore di preference.
        # Un film puo' essere "voglio guardarlo" senza essere ne' piaciuto ne'
        # visto, e puo' restare nei preferiti dopo averlo visto. Infilarlo in
        # preference (che vale 'liked'/'disliked') avrebbe significato che
        # metterlo in lista cancella il like.
        # Le serie NON usano questa colonna: hanno user_series_tracking con i
        # loro tre stati, che porta anche la stagione.
        _uts_cols = {r[1] for r in cur.execute("PRAGMA table_info(user_title_state)").fetchall()}
        if "watchlist" not in _uts_cols:
            cur.execute("ALTER TABLE user_title_state ADD COLUMN watchlist INTEGER NOT NULL DEFAULT 0")

        # home_picks creata qui (anche se ensure_home_picks_table la ricrea idempotentemente)
        # così l'indice qui sotto può essere creato in init_db senza dipendere da chiamate lazy.
        cur.execute("""
            CREATE TABLE IF NOT EXISTS home_picks (
                id           INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id      INTEGER NOT NULL,
                pick_date    TEXT NOT NULL,
                title        TEXT NOT NULL,
                content_type TEXT NOT NULL,
                reason       TEXT,
                score        REAL,
                poster_url   TEXT,
                tmdb_id      INTEGER
            )
        """)

        # ─── Indici per performance query frequenti ────────────────────────────
        # Profilo utente: SELECT ... FROM searches WHERE user_id = ? ORDER BY created_at DESC
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_searches_user_created
            ON searches (user_id, created_at DESC)
        """)

        # Profilo: SELECT ... FROM daily_recommendations WHERE user_id = ? AND rec_date = ?
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_daily_recs_user_date
            ON daily_recommendations (user_id, rec_date)
        """)

        # Home loggata: SELECT ... FROM home_picks WHERE user_id = ? AND pick_date = ?
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_home_picks_user_date
            ON home_picks (user_id, pick_date)
        """)

        # Profilo: SELECT ... FROM user_title_state WHERE user_id = ? AND content_type = ?
        # (l'UNIQUE su user_id+title+content_type non aiuta perché title è in mezzo)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_uts_user_ctype
            ON user_title_state (user_id, content_type)
        """)

        # ─── Tracking serie TV: watchlist / watching / completed ─────────────
        # Usato dalla pagina /le-mie-serie e dalle notifiche "nuova stagione".
        # Sostituisce il binario `seen` di user_title_state per le serie (i film
        # restano sul vecchio modello). PRIMARY KEY composta = upsert nativo.
        cur.execute("""
            CREATE TABLE IF NOT EXISTS user_series_tracking (
                user_id               INTEGER NOT NULL,
                tmdb_id               INTEGER NOT NULL,
                title                 TEXT NOT NULL,
                poster_url            TEXT,
                status                TEXT NOT NULL,
                current_season        INTEGER,
                total_seasons_at_save INTEGER,
                created_at            TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at            TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (user_id, tmdb_id),
                FOREIGN KEY (user_id) REFERENCES users(id)
            )
        """)
        # Index per /le-mie-serie filter by status
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_user_series_tracking_status
            ON user_series_tracking (user_id, status, updated_at DESC)
        """)

        # ─── Cache info stagioni TMDb per detection nuove stagioni ──────────
        # Refresh lazy ogni 24h (vedi get_series_seasons_info / refresh_*).
        # status TMDb: "Returning Series" | "Ended" | "Canceled" | "In Production".
        # Detection: JOIN user_series_tracking ⋈ qui WHERE total_seasons > total_seasons_at_save.
        cur.execute("""
            CREATE TABLE IF NOT EXISTS series_seasons_cache (
                tmdb_id        INTEGER PRIMARY KEY,
                title          TEXT,
                total_seasons  INTEGER NOT NULL DEFAULT 0,
                status         TEXT,
                last_air_date  TEXT,
                cached_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)

        # ─── Cache episodi per stagione (per sezione "Episodi" detail page) ───
        # Lista episodi per ogni stagione di una serie. Refresh lazy ogni 7 gg
        # (gli episodi futuri possono essere annunciati, i titoli cambiare).
        # episodes_json = JSON serializzato di lista di dict episodio con
        # campi: ep, title, overview, air_date, runtime, still_url.
        cur.execute("""
            CREATE TABLE IF NOT EXISTS series_episodes_cache (
                tmdb_id        INTEGER NOT NULL,
                season_number  INTEGER NOT NULL,
                episodes_json  TEXT,
                cached_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (tmdb_id, season_number)
            )
        """)

        # ─── Streaming alerts (lead generation per titoli non disponibili) ────
        # Quando un titolo NON è ancora in streaming, l'utente lascia
        # l'email per essere avvisato quando arriva. Tabella semplice: email +
        # tmdb_id + content_type. user_id opzionale (utente loggato).
        # Future: cron job che controlla TMDb providers per ogni alert attivo,
        # quando il titolo arriva su una piattaforma manda email e marca notified.
        # Per ora: solo raccolta lead. UNIQUE(email, tmdb_id, content_type) evita
        # duplicati se lo stesso utente clicca più volte.
        cur.execute("""
            CREATE TABLE IF NOT EXISTS streaming_alerts (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                email           TEXT NOT NULL,
                tmdb_id         INTEGER NOT NULL,
                content_type    TEXT NOT NULL,
                title           TEXT,
                user_id         INTEGER,
                notified_at     TIMESTAMP,
                created_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(email, tmdb_id, content_type)
            )
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_streaming_alerts_pending
            ON streaming_alerts (tmdb_id, content_type)
            WHERE notified_at IS NULL
        """)
        # ───────────────────────────────────────────────────────────────────────

        # Feedback sulla QUALITÀ della lista di consigli prodotta dall'algoritmo
        # (microform su results.html). Funziona anche per anonimi: chiave =
        # session_id. user_id valorizzato solo se loggato. Liste salvate in JSON.
        cur.execute("""
            CREATE TABLE IF NOT EXISTS recommendation_feedback (
                id                  INTEGER PRIMARY KEY AUTOINCREMENT,
                session_id          TEXT,
                user_id             INTEGER,
                rating              INTEGER NOT NULL,
                seed_titles         TEXT,
                recommended_titles  TEXT,
                complaint_buttons   TEXT,
                free_text           TEXT,
                created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_recfeedback_created
            ON recommendation_feedback (created_at)
        """)
        # ───────────────────────────────────────────────────────────────────────

        conn.commit()
    finally:
        conn.close()

    # Tabella dei token dell'app nativa. Chiamata qui e non inline perche'
    # apre una connessione propria: init_db() ha gia' la sua aperta, e
    # annidare due connessioni su SQLite e' una fonte di blocchi.
    init_api_tokens()

    # Stesso motivo: connessione propria, fuori da quella di init_db().
    init_coda_social()
    aggiungi_colonna_extra_coda()


def add_streaming_alert(email: str, tmdb_id: int, content_type: str,
                        title: str | None = None, user_id: int | None = None) -> bool:
    """
    Registra un alert per il titolo. Restituisce True se inserito, False se
    già esistente (idempotente). Usa INSERT OR IGNORE per gestire il vincolo
    UNIQUE senza sollevare eccezione.
    """
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("""
            INSERT OR IGNORE INTO streaming_alerts
                (email, tmdb_id, content_type, title, user_id)
            VALUES (?, ?, ?, ?, ?)
        """, (email.strip().lower(), int(tmdb_id), content_type, title, user_id))
        conn.commit()
        return cur.rowcount > 0
    finally:
        conn.close()


def count_streaming_alerts_for_title(tmdb_id: int, content_type: str) -> int:
    """Conta quante persone aspettano questo titolo (utile per social proof
    futuro tipo 'X persone in attesa'). Per ora non usata nel template ma
    pronta per quando vorrai aggiungere il counter."""
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT COUNT(*) FROM streaming_alerts
            WHERE tmdb_id = ? AND content_type = ? AND notified_at IS NULL
        """, (int(tmdb_id), content_type))
        row = cur.fetchone()
        return int(row[0]) if row else 0
    finally:
        conn.close()


def list_streaming_alerts(limit: int = 200, offset: int = 0) -> list[dict]:
    """
    Lista degli alert raccolti, più recenti prima. Aggregati con il titolo
    e tmdb_id così l'admin vede in un colpo d'occhio "chi ha chiesto cosa".
    Restituisce dict per essere passato direttamente al template.
    """
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT id, email, tmdb_id, content_type, title, user_id,
                   notified_at, created_at
            FROM streaming_alerts
            ORDER BY created_at DESC
            LIMIT ? OFFSET ?
        """, (int(limit), int(offset)))
        rows = cur.fetchall()
        return [{
            "id":           r[0],
            "email":        r[1],
            "tmdb_id":      r[2],
            "content_type": r[3],
            "title":        r[4],
            "user_id":      r[5],
            "notified_at":  r[6],
            "created_at":   r[7],
        } for r in rows]
    finally:
        conn.close()


def streaming_alerts_stats() -> dict:
    """
    Statistiche aggregate sugli alert raccolti. Usato in admin per overview.
    - total_alerts: count totale di alert (incluse email duplicate cross-titoli)
    - unique_emails: count di email distinte (lead unici raccolti)
    - total_titles: count di titoli distinti per cui si aspetta uno streaming
    - pending: alert ancora da notificare (notified_at IS NULL)
    - last_7d: alert creati negli ultimi 7 giorni
    """
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM streaming_alerts")
        total = cur.fetchone()[0] or 0
        cur.execute("SELECT COUNT(DISTINCT email) FROM streaming_alerts")
        unique_emails = cur.fetchone()[0] or 0
        cur.execute("SELECT COUNT(DISTINCT tmdb_id || '_' || content_type) FROM streaming_alerts")
        total_titles = cur.fetchone()[0] or 0
        cur.execute("SELECT COUNT(*) FROM streaming_alerts WHERE notified_at IS NULL")
        pending = cur.fetchone()[0] or 0
        cur.execute("""
            SELECT COUNT(*) FROM streaming_alerts
            WHERE created_at >= datetime('now', '-7 days')
        """)
        last_7d = cur.fetchone()[0] or 0
        return {
            "total_alerts":  int(total),
            "unique_emails": int(unique_emails),
            "total_titles":  int(total_titles),
            "pending":       int(pending),
            "last_7d":       int(last_7d),
        }
    finally:
        conn.close()


def list_pending_streaming_alerts(limit: int = 500) -> list[dict]:
    """Alert ancora da notificare (notified_at IS NULL)."""
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT id, email, tmdb_id, content_type, title, user_id
            FROM streaming_alerts
            WHERE notified_at IS NULL
            ORDER BY created_at ASC
            LIMIT ?
        """, (int(limit),))
        rows = cur.fetchall()
        return [{
            "id": r[0], "email": r[1], "tmdb_id": r[2],
            "content_type": r[3], "title": r[4], "user_id": r[5],
        } for r in rows]
    finally:
        conn.close()


def mark_streaming_alert_notified(alert_id: int):
    """Marca un alert come notificato (imposta notified_at = adesso)."""
    conn = get_connection()
    try:
        conn.execute(
            "UPDATE streaming_alerts SET notified_at = CURRENT_TIMESTAMP WHERE id = ?",
            (int(alert_id),),
        )
        conn.commit()
    finally:
        conn.close()


def top_requested_titles(limit: int = 10) -> list[dict]:
    """
    Top N titoli più richiesti (con più alert ancora pending). Utile per
    capire dove c'è più domanda di prodotto. Restituisce title, tmdb_id,
    content_type, alert_count ordinati per count desc.
    """
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT title, tmdb_id, content_type, COUNT(*) as alert_count
            FROM streaming_alerts
            WHERE notified_at IS NULL
            GROUP BY tmdb_id, content_type
            ORDER BY alert_count DESC, MAX(created_at) DESC
            LIMIT ?
        """, (int(limit),))
        rows = cur.fetchall()
        return [{
            "title":        r[0] or "(senza titolo)",
            "tmdb_id":      r[1],
            "content_type": r[2],
            "alert_count":  int(r[3]),
        } for r in rows]
    finally:
        conn.close()


def create_search(user_id: int, seed_titles: str, content_type: str):
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO searches (user_id, seed_titles, content_type)
            VALUES (?, ?, ?)
            """,
            (user_id, seed_titles, content_type)
        )
        conn.commit()
        search_id = cur.lastrowid
    finally:
        conn.close()
    return search_id


def get_searches_by_user(user_id: int, limit: int = 10):
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT id, user_id, seed_titles, content_type, created_at
            FROM searches
            WHERE user_id = ?
            ORDER BY created_at DESC, id DESC
            LIMIT ?
            """,
            (user_id, limit)
        )
        rows = cur.fetchall()
    finally:
        conn.close()
    return rows

def save_feedback(user_id: int, title: str, content_type: str, feedback_type: str):
    conn = get_connection()
    try:
        cur = conn.cursor()

        cur.execute(
            """
            INSERT INTO user_feedback (user_id, title, content_type, feedback_type)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(user_id, title, content_type)
            DO UPDATE SET feedback_type = excluded.feedback_type
            """,
            (user_id, title, content_type, feedback_type)
        )

        conn.commit()
    finally:
        conn.close()

def get_feedback_by_user(user_id: int):
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT title, content_type, feedback_type
            FROM user_feedback
            WHERE user_id = ?
            """,
            (user_id,)
        )
        rows = cur.fetchall()
    finally:
        conn.close()
    return rows


def get_excluded_titles_by_user(user_id: int, content_type: str):
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT title
            FROM user_feedback
            WHERE user_id = ?
              AND content_type = ?
              AND feedback_type IN ('seen', 'disliked')
            """,
            (user_id, content_type)
        )
        rows = cur.fetchall()
    finally:
        conn.close()
    return [row["title"].strip().lower() for row in rows]

def get_liked_titles_by_user(user_id: int, content_type: str | None = None):
    conn = get_connection()
    try:
        cur = conn.cursor()

        if content_type:
            cur.execute(
                """
                SELECT DISTINCT title, content_type, created_at
                FROM user_feedback
                WHERE user_id = ?
                  AND feedback_type = 'liked'
                  AND content_type = ?
                ORDER BY created_at DESC, title ASC
                """,
                (user_id, content_type)
            )
        else:
            cur.execute(
                """
                SELECT DISTINCT title, content_type, created_at
                FROM user_feedback
                WHERE user_id = ?
                  AND feedback_type = 'liked'
                ORDER BY created_at DESC, title ASC
                """,
                (user_id,)
            )

        rows = cur.fetchall()
    finally:
        conn.close()
    return rows

# ⚠️ Istanze non ancora passate da init_db() (o avviate da uno script che non
# lo chiama): senza questa guardia la prima query su watchlist esploderebbe
# con "no such column". Il flag evita la PRAGMA a ogni chiamata — questa
# funzione sta sulla strada di ogni scheda aperta.
_watchlist_pronta = False


def _assicura_colonna_watchlist():
    global _watchlist_pronta
    if _watchlist_pronta:
        return
    conn = get_connection()
    try:
        cur = conn.cursor()
        cols = {r[1] for r in cur.execute("PRAGMA table_info(user_title_state)").fetchall()}
        if cols and "watchlist" not in cols:
            cur.execute("ALTER TABLE user_title_state ADD COLUMN watchlist INTEGER NOT NULL DEFAULT 0")
            conn.commit()
        _watchlist_pronta = True
    except Exception:
        pass
    finally:
        conn.close()


def upsert_title_state(user_id: int, title: str, content_type: str, seen=None,
                       preference=None, watchlist=None):
    """None = lascia il valore com'e'. Vale per tutti e tre i campi."""
    _assicura_colonna_watchlist()
    conn = get_connection()
    try:
        cur = conn.cursor()

        cur.execute(
            """
            SELECT id, seen, preference, watchlist
            FROM user_title_state
            WHERE user_id = ? AND title = ? AND content_type = ?
            """,
            (user_id, title, content_type)
        )
        existing = cur.fetchone()

        if existing:
            new_seen = existing["seen"] if seen is None else seen
            new_preference = existing["preference"] if preference is None else preference
            new_watchlist = existing["watchlist"] if watchlist is None else watchlist

            cur.execute(
                """
                UPDATE user_title_state
                SET seen = ?, preference = ?, watchlist = ?,
                    updated_at = CURRENT_TIMESTAMP
                WHERE user_id = ? AND title = ? AND content_type = ?
                """,
                (new_seen, new_preference, new_watchlist,
                 user_id, title, content_type)
            )
        else:
            cur.execute(
                """
                INSERT INTO user_title_state
                    (user_id, title, content_type, seen, preference, watchlist)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    user_id,
                    title,
                    content_type,
                    0 if seen is None else seen,
                    preference,
                    0 if watchlist is None else watchlist,
                )
            )

        conn.commit()
    finally:
        conn.close()


def get_title_state(user_id: int, title: str, content_type: str):
    # ⚠️ watchlist DEVE stare in questo SELECT: /feedback la legge da qui per
    # invertire l'interruttore. Senza, sqlite3.Row solleva sulla colonna
    # assente, il ramo di sicurezza ripiega su 0, e il bottone mette in lista
    # ma non toglie mai. Trovato in prova il 04/12/2026, non in produzione.
    _assicura_colonna_watchlist()
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT seen, preference, watchlist
            FROM user_title_state
            WHERE user_id = ? AND title = ? AND content_type = ?
            """,
            (user_id, title, content_type)
        )
        row = cur.fetchone()
    finally:
        conn.close()
    return row


def get_seen_titles_by_user(user_id: int, content_type: str):
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT title
            FROM user_title_state
            WHERE user_id = ?
              AND content_type = ?
              AND seen = 1
            """,
            (user_id, content_type)
        )
        rows = cur.fetchall()
    finally:
        conn.close()
    return [row["title"].strip().lower() for row in rows]


def get_seen_titles_full(user_id: int, content_type: str | None = None):
    """Variante "ricca" di get_seen_titles_by_user: ritorna dict con
    title, content_type, updated_at, ordinati per updated_at desc.
    Usata da /la-mia-raccolta per il tab "Visti" che combina film visti
    e serie completate.
    """
    conn = get_connection()
    try:
        cur = conn.cursor()
        if content_type:
            cur.execute(
                """
                SELECT title, content_type, updated_at
                FROM user_title_state
                WHERE user_id = ? AND content_type = ? AND seen = 1
                ORDER BY updated_at DESC
                """,
                (user_id, content_type)
            )
        else:
            cur.execute(
                """
                SELECT title, content_type, updated_at
                FROM user_title_state
                WHERE user_id = ? AND seen = 1
                ORDER BY updated_at DESC
                """,
                (user_id,)
            )
        rows = cur.fetchall()
    finally:
        conn.close()
    return rows


def get_watchlist_titles_full(user_id: int, content_type: str | None = None):
    """I titoli segnati "voglio guardarlo", piu' recenti prima.

    Gemella di get_seen_titles_full: stessa forma del risultato, cosi'
    /la-mia-raccolta li puo' unire alle serie in watchlist nella stessa
    scheda senza trattarli in modo diverso.
    """
    _assicura_colonna_watchlist()
    conn = get_connection()
    try:
        cur = conn.cursor()
        if content_type:
            cur.execute(
                """
                SELECT title, content_type, updated_at
                FROM user_title_state
                WHERE user_id = ? AND content_type = ? AND watchlist = 1
                ORDER BY updated_at DESC
                """,
                (user_id, content_type)
            )
        else:
            cur.execute(
                """
                SELECT title, content_type, updated_at
                FROM user_title_state
                WHERE user_id = ? AND watchlist = 1
                ORDER BY updated_at DESC
                """,
                (user_id,)
            )
        rows = cur.fetchall()
    finally:
        conn.close()
    return rows


def get_disliked_titles_by_user(user_id: int, content_type: str):
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT title
            FROM user_title_state
            WHERE user_id = ?
              AND content_type = ?
              AND preference = 'disliked'
            """,
            (user_id, content_type)
        )
        rows = cur.fetchall()
    finally:
        conn.close()
    return [row["title"].strip().lower() for row in rows]


def get_liked_states_by_user(user_id: int, content_type: str | None = None):
    conn = get_connection()
    try:
        cur = conn.cursor()

        if content_type:
            cur.execute(
                """
                SELECT uts.title, uts.content_type, uts.seen, uts.preference, uts.updated_at,
                       MAX(dr.poster_url) as poster_url
                FROM user_title_state uts
                LEFT JOIN daily_recommendations dr
                    ON uts.title = dr.title
                    AND uts.content_type = dr.content_type
                    AND dr.user_id = uts.user_id
                WHERE uts.user_id = ?
                  AND uts.content_type = ?
                  AND uts.preference = 'liked'
                GROUP BY uts.title, uts.content_type
                ORDER BY uts.updated_at DESC, uts.title ASC
                """,
                (user_id, content_type)
            )
        else:
            cur.execute(
                """
                SELECT uts.title, uts.content_type, uts.seen, uts.preference, uts.updated_at,
                       MAX(dr.poster_url) as poster_url
                FROM user_title_state uts
                LEFT JOIN daily_recommendations dr
                    ON uts.title = dr.title
                    AND uts.content_type = dr.content_type
                    AND dr.user_id = uts.user_id
                WHERE uts.user_id = ?
                  AND uts.preference = 'liked'
                GROUP BY uts.title, uts.content_type
                ORDER BY uts.updated_at DESC, uts.title ASC
                """,
                (user_id,)
            )

        rows = cur.fetchall()
    finally:
        conn.close()
    return rows

def get_title_states_map(user_id: int, content_type: str):
    _assicura_colonna_watchlist()
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT title, seen, preference, watchlist
            FROM user_title_state
            WHERE user_id = ? AND content_type = ?
            """,
            (user_id, content_type)
        )
        rows = cur.fetchall()
    finally:
        conn.close()

    result = {}
    for row in rows:
        key = row["title"].strip().lower()
        result[key] = {
            "seen": row["seen"],
            "preference": row["preference"],
            "watchlist": row["watchlist"],
        }

    return result


# ─── Series tracking helpers ────────────────────────────────────────────
# Tabella user_series_tracking: vedi schema in init_db().
# 3 stati ammessi (validati lato API in main.py prima di chiamare set_):
#   - 'watchlist'  voglio guardare
#   - 'watching'   sto guardando (current_season indica dove sono arrivato)
#   - 'completed'  finito
# total_seasons_at_save è uno snapshot del numero di stagioni TMDb al momento
# del set: usato in Phase 2 per detection "nuova stagione disponibile".

_SERIES_TRACKING_STATUSES = ("watchlist", "watching", "completed")

def set_series_tracking(user_id: int, tmdb_id: int, title: str,
                        status: str, current_season: int | None = None,
                        total_seasons_at_save: int | None = None,
                        poster_url: str = ""):
    """Upsert su (user_id, tmdb_id). Idempotente.
    Solleva ValueError se status non valido (linea di difesa: l'API valida già).
    """
    if status not in _SERIES_TRACKING_STATUSES:
        raise ValueError(f"status invalido: {status}")

    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO user_series_tracking
                (user_id, tmdb_id, title, poster_url, status,
                 current_season, total_seasons_at_save, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(user_id, tmdb_id) DO UPDATE SET
                title                 = excluded.title,
                poster_url            = excluded.poster_url,
                status                = excluded.status,
                current_season        = excluded.current_season,
                total_seasons_at_save = excluded.total_seasons_at_save,
                updated_at            = CURRENT_TIMESTAMP
            """,
            (user_id, tmdb_id, title, poster_url, status,
             current_season, total_seasons_at_save)
        )
        conn.commit()
    finally:
        conn.close()


def delete_series_tracking(user_id: int, tmdb_id: int) -> bool:
    """Rimuove la serie dal tracking. Ritorna True se cancellata, False se assente."""
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            "DELETE FROM user_series_tracking WHERE user_id = ? AND tmdb_id = ?",
            (user_id, tmdb_id)
        )
        deleted = cur.rowcount > 0
        conn.commit()
    finally:
        conn.close()
    return deleted


def get_series_tracking(user_id: int, tmdb_id: int):
    """Riga singola, None se assente. Usato dalla detail page per pre-popolare il widget."""
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT user_id, tmdb_id, title, poster_url, status,
                   current_season, total_seasons_at_save, updated_at
            FROM user_series_tracking
            WHERE user_id = ? AND tmdb_id = ?
            """,
            (user_id, tmdb_id)
        )
        row = cur.fetchone()
    finally:
        conn.close()
    return row


def list_series_tracking(user_id: int, status: str | None = None):
    """Lista tutte le serie tracciate, opzionalmente filtrate per status.
    Ordinate per updated_at desc (le più recenti prima).
    """
    conn = get_connection()
    try:
        cur = conn.cursor()
        if status:
            cur.execute(
                """
                SELECT tmdb_id, title, poster_url, status,
                       current_season, total_seasons_at_save, updated_at
                FROM user_series_tracking
                WHERE user_id = ? AND status = ?
                ORDER BY updated_at DESC
                """,
                (user_id, status)
            )
        else:
            cur.execute(
                """
                SELECT tmdb_id, title, poster_url, status,
                       current_season, total_seasons_at_save, updated_at
                FROM user_series_tracking
                WHERE user_id = ?
                ORDER BY updated_at DESC
                """,
                (user_id,)
            )
        rows = cur.fetchall()
    finally:
        conn.close()
    return rows


# ─── series_seasons_cache helpers ───────────────────────────────────────
# Detection nuove stagioni: cache TMDb info di seasons/status/last_air_date.
# Refresh logic vive in main.py (dipende da TMDb fetch). Qui solo R/W.

def get_series_seasons_cache(tmdb_id: int):
    """Riga sqlite3.Row o None se cache miss."""
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT tmdb_id, title, total_seasons, status, last_air_date, cached_at
            FROM series_seasons_cache
            WHERE tmdb_id = ?
            """,
            (tmdb_id,)
        )
        row = cur.fetchone()
    finally:
        conn.close()
    return row


def get_series_seasons_cache_batch(tmdb_ids: list):
    """Lookup batch. Ritorna dict {tmdb_id: row}."""
    if not tmdb_ids:
        return {}
    conn = get_connection()
    try:
        cur = conn.cursor()
        placeholders = ",".join("?" for _ in tmdb_ids)
        cur.execute(
            f"""
            SELECT tmdb_id, title, total_seasons, status, last_air_date, cached_at
            FROM series_seasons_cache
            WHERE tmdb_id IN ({placeholders})
            """,
            tmdb_ids
        )
        rows = cur.fetchall()
    finally:
        conn.close()
    return {r["tmdb_id"]: r for r in rows}


def upsert_series_seasons_cache(tmdb_id: int, title: str = "",
                                 total_seasons: int = 0, status: str = "",
                                 last_air_date: str = ""):
    """Salva o aggiorna la cache season per una serie. cached_at = NOW.
    Idempotente. Chiamato dal refresher (sincrono o background)."""
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO series_seasons_cache
                (tmdb_id, title, total_seasons, status, last_air_date, cached_at)
            VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(tmdb_id) DO UPDATE SET
                title         = excluded.title,
                total_seasons = excluded.total_seasons,
                status        = excluded.status,
                last_air_date = excluded.last_air_date,
                cached_at     = CURRENT_TIMESTAMP
            """,
            (tmdb_id, title, total_seasons, status, last_air_date)
        )
        conn.commit()
    finally:
        conn.close()


# ─── series_episodes_cache helpers ──────────────────────────────────────
# Cache lista episodi per (tmdb_id, season_number). TTL 7 giorni.
# Restituisce dict {episodes: [...], cached_at: timestamp} se in cache valida,
# None se assente o scaduta. Il caller deve gestire il fetch + save.

def get_series_episodes_cache(tmdb_id: int, season_number: int,
                              max_age_days: int = 7) -> dict | None:
    """Restituisce dict {'episodes': list, 'cached_at': str} se in cache e
    non scaduta, None altrimenti. episodes è già deserializzato JSON→list."""
    import json
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT episodes_json, cached_at FROM series_episodes_cache
            WHERE tmdb_id = ? AND season_number = ?
              AND cached_at >= datetime('now', ?)
            """,
            (int(tmdb_id), int(season_number), f"-{int(max_age_days)} days")
        )
        row = cur.fetchone()
        if not row:
            return None
        try:
            episodes = json.loads(row[0]) if row[0] else []
        except (TypeError, ValueError):
            return None
        return {"episodes": episodes, "cached_at": row[1]}
    finally:
        conn.close()


def upsert_series_episodes_cache(tmdb_id: int, season_number: int,
                                  episodes: list):
    """Salva o aggiorna la cache episodi per (tmdb_id, season_number).
    episodes = lista di dict episodio (verrà serializzata in JSON)."""
    import json
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO series_episodes_cache
                (tmdb_id, season_number, episodes_json, cached_at)
            VALUES (?, ?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(tmdb_id, season_number) DO UPDATE SET
                episodes_json = excluded.episodes_json,
                cached_at     = CURRENT_TIMESTAMP
            """,
            (int(tmdb_id), int(season_number), json.dumps(episodes, ensure_ascii=False))
        )
        conn.commit()
    finally:
        conn.close()



def ensure_home_picks_table():
    conn = get_connection()
    try:
        cursor = conn.cursor()
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS home_picks (
            id           INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id      INTEGER NOT NULL,
            pick_date    TEXT NOT NULL,
            title        TEXT NOT NULL,
            content_type TEXT NOT NULL,
            reason       TEXT,
            score        REAL,
            poster_url   TEXT,
            tmdb_id      INTEGER
        )
        """)
        conn.commit()
    finally:
        conn.close()


def get_home_picks(user_id: int, pick_date: str) -> list:
    """Restituisce i picks del carosello home per oggi. [] se non ancora calcolati."""
    ensure_home_picks_table()
    conn = get_connection()
    try:
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        cursor.execute("""
            SELECT title, content_type, reason, score, poster_url, tmdb_id
            FROM home_picks
            WHERE user_id = ? AND pick_date = ?
            ORDER BY id ASC
        """, (user_id, pick_date))
        rows = cursor.fetchall()
    finally:
        conn.close()
    return [dict(r) for r in rows]


def save_home_picks(user_id: int, pick_date: str, picks: list):
    """Salva i picks del carosello home. Elimina prima quelli vecchi dello stesso giorno."""
    ensure_home_picks_table()
    conn = get_connection()
    try:
        cursor = conn.cursor()
        cursor.execute(
            "DELETE FROM home_picks WHERE user_id = ? AND pick_date = ?",
            (user_id, pick_date)
        )
        for p in picks:
            cursor.execute("""
                INSERT INTO home_picks
                    (user_id, pick_date, title, content_type, reason, score, poster_url, tmdb_id)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                user_id, pick_date,
                p.get("title", ""),
                p.get("content_type", ""),
                p.get("reason", ""),
                p.get("score"),
                p.get("poster_url", ""),
                p.get("tmdb_id"),
            ))
        conn.commit()
    finally:
        conn.close()


def get_user_stats(user_id: int) -> dict:
    """
    Calcola statistiche complete del profilo utente:
    contatori, titoli preferiti, visti, ricerche totali.
    """
    conn = get_connection()
    try:
        cur = conn.cursor()

        # Totale ricerche
        cur.execute("SELECT COUNT(*) as cnt FROM searches WHERE user_id = ?", (user_id,))
        total_searches = cur.fetchone()["cnt"]

        # Titoli preferiti
        cur.execute("""
            SELECT title, content_type, updated_at
            FROM user_title_state
            WHERE user_id = ? AND preference = 'liked'
            ORDER BY updated_at DESC
        """, (user_id,))
        liked = [dict(r) for r in cur.fetchall()]

        # Titoli visti
        cur.execute("""
            SELECT title, content_type, updated_at
            FROM user_title_state
            WHERE user_id = ? AND seen = 1
            ORDER BY updated_at DESC
        """, (user_id,))
        seen = [dict(r) for r in cur.fetchall()]

        # Ricerche recenti (last 20 per stats generi)
        cur.execute("""
            SELECT seed_titles, content_type FROM searches
            WHERE user_id = ?
            ORDER BY created_at DESC
            LIMIT 20
        """, (user_id,))
        recent_searches = [dict(r) for r in cur.fetchall()]

    finally:
        conn.close()
    return {
        "total_searches": total_searches,
        "liked": liked,
        "seen": seen,
        "recent_searches": recent_searches,
        "liked_count": len(liked),
        "seen_count": len(seen),
        "movie_liked": sum(1 for x in liked if x["content_type"] == "movie"),
        "tv_liked": sum(1 for x in liked if x["content_type"] == "tv"),
    }


def save_user_onboarding(user_id: int, content_pref: str, platforms: list):
    """Salva preferenze raccolte durante la registrazione."""
    conn = get_connection()
    try:
        cursor = conn.cursor()

        # Assicura che la tabella esista
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS user_preferences (
                user_id      INTEGER PRIMARY KEY,
                content_pref TEXT,    -- 'movie', 'tv', 'both'
                platforms    TEXT,    -- JSON list es. '["netflix","prime"]'
                updated_at   TEXT DEFAULT (datetime('now'))
            )
        """)

        import json
        cursor.execute("""
            INSERT INTO user_preferences (user_id, content_pref, platforms)
            VALUES (?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET
                content_pref = excluded.content_pref,
                platforms    = excluded.platforms,
                updated_at   = datetime('now')
        """, (user_id, content_pref, json.dumps(platforms)))

        conn.commit()
    finally:
        conn.close()


def get_user_preferences(user_id: int) -> dict:
    """Recupera preferenze onboarding dell'utente."""
    conn = get_connection()
    try:
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS user_preferences (
                user_id INTEGER PRIMARY KEY, content_pref TEXT,
                platforms TEXT, updated_at TEXT DEFAULT (datetime('now'))
            )
        """)
        cursor.execute(
            "SELECT content_pref, platforms FROM user_preferences WHERE user_id = ?",
            (user_id,)
        )
        row = cursor.fetchone()
    finally:
        conn.close()
    if not row:
        return {}
    import json
    return {
        "content_pref": row["content_pref"] or "both",
        "platforms":    json.loads(row["platforms"] or "[]"),
    }


def get_admin_stats() -> dict:
    """Statistiche aggregate per la pagina admin."""
    conn = get_connection()
    try:
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()

        # Assicura tabelle opzionali esistano
        cur.execute("""CREATE TABLE IF NOT EXISTS user_preferences (
            user_id INTEGER PRIMARY KEY, content_pref TEXT,
            platforms TEXT, updated_at TEXT DEFAULT (datetime('now'))
        )""")
        cur.execute("""CREATE TABLE IF NOT EXISTS searches (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER, seed_titles TEXT,
            content_type TEXT, created_at TEXT DEFAULT (datetime('now'))
        )""")
        cur.execute("""CREATE TABLE IF NOT EXISTS user_title_state (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER, title TEXT, content_type TEXT,
            seen INTEGER DEFAULT 0, preference TEXT,
            updated_at TEXT DEFAULT (datetime('now'))
        )""")
        cur.execute("""CREATE TABLE IF NOT EXISTS user_activity (
            user_id INTEGER NOT NULL, day TEXT NOT NULL,
            PRIMARY KEY (user_id, day)
        )""")
        conn.commit()

        def count(sql, params=()):
            try:
                cur.execute(sql, params)
                row = cur.fetchone()
                return row[0] if row else 0
            except Exception:
                return 0

        total_users    = count("SELECT COUNT(*) FROM users")
        new_users_7d   = count("SELECT COUNT(*) FROM users WHERE created_at >= datetime('now', '-7 days')")
        total_searches = count("SELECT COUNT(*) FROM searches")
        total_liked    = count("SELECT COUNT(*) FROM user_title_state WHERE preference = 'liked'")
        total_seen     = count("SELECT COUNT(*) FROM user_title_state WHERE seen = 1")

        # Account fermi su /completa-profilo: creati via Google ma senza
        # consensi. Serve a misurare quanto costa lo step aggiuntivo: se
        # questo numero cresce, l'attrito e' reale; se resta basso, un calo
        # delle registrazioni via Google viene da altro.
        # count() restituisce 0 se la colonna non esiste ancora (istanza non
        # migrata), quindi la pagina non si rompe mai.
        onboarding_pendenti = count(
            "SELECT COUNT(*) FROM users WHERE onboarding_done = 0")
        # Denominatore: account creati DA QUANDO la colonna esiste. Senza
        # questo, la percentuale sarebbe calcolata sui 205 utenti storici e
        # risulterebbe sempre vicina a zero, cioe' inutile.
        onboarding_recenti = count(
            "SELECT COUNT(*) FROM users WHERE created_at >= datetime('now', '-30 days')")

        try:
            cur.execute("""
                SELECT
                    u.id, u.email, u.first_name, u.last_name,
                    u.birth_date, u.created_at, u.last_seen, u.signup_source,
                    COUNT(DISTINCT s.id) as n_searches,
                    COUNT(DISTINCT CASE WHEN ts.preference = 'liked' THEN ts.id END) as n_liked,
                    COUNT(DISTINCT CASE WHEN ts.seen = 1 THEN ts.id END) as n_seen,
                    COUNT(DISTINCT a.day) as active_days_total,
                    COUNT(DISTINCT CASE WHEN a.day >= date('now','-30 days') THEN a.day END) as active_days_30d,
                    p.content_pref, p.platforms
                FROM users u
                LEFT JOIN searches s ON s.user_id = u.id
                LEFT JOIN user_title_state ts ON ts.user_id = u.id
                LEFT JOIN user_activity a ON a.user_id = u.id
                LEFT JOIN user_preferences p ON p.user_id = u.id
                GROUP BY u.id
                ORDER BY u.created_at DESC
            """)
            users = [dict(r) for r in cur.fetchall()]
        except Exception as e:
            users = []

    finally:
        conn.close()
    return {
        "total_users":    total_users,
        "new_users_7d":   new_users_7d,
        "onboarding_pendenti": onboarding_pendenti,
        "onboarding_recenti":  onboarding_recenti,
        "total_searches": total_searches,
        "total_liked":    total_liked,
        "total_seen":     total_seen,
        "users":          users,
    }


def get_poster_cache(titles_types: list) -> dict:
    """
    Recupera poster e tmdb_id dalla cache DB per una lista di (title, content_type).
    Ritorna dict: {(title, content_type): {"poster_url": ..., "tmdb_id": ...}}
    """
    if not titles_types:
        return {}
    conn = get_connection()
    try:
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS poster_cache (
                title        TEXT NOT NULL,
                content_type TEXT NOT NULL,
                poster_url   TEXT,
                tmdb_id      INTEGER,
                updated_at   TEXT DEFAULT (datetime('now')),
                PRIMARY KEY (title, content_type)
            )
        """)
        conn.commit()

        placeholders = ",".join("(?,?)" for _ in titles_types)
        flat = [x for pair in titles_types for x in pair]
        cur.execute(f"""
            SELECT title, content_type, poster_url, tmdb_id
            FROM poster_cache
            WHERE (title, content_type) IN ({placeholders})
        """, flat)
        result = {}
        for row in cur.fetchall():
            result[(row["title"], row["content_type"])] = {
                "poster_url": row["poster_url"] or "",
                "tmdb_id":    row["tmdb_id"],
            }
    finally:
        conn.close()
    return result


def save_poster_cache(entries: list):
    """
    Salva poster e tmdb_id nella cache DB.
    entries: [{"title": ..., "content_type": ..., "poster_url": ..., "tmdb_id": ...}]
    """
    if not entries:
        return
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS poster_cache (
                title TEXT NOT NULL, content_type TEXT NOT NULL,
                poster_url TEXT, tmdb_id INTEGER,
                updated_at TEXT DEFAULT (datetime('now')),
                PRIMARY KEY (title, content_type)
            )
        """)
        for e in entries:
            cur.execute("""
                INSERT INTO poster_cache (title, content_type, poster_url, tmdb_id)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(title, content_type) DO UPDATE SET
                    poster_url = excluded.poster_url,
                    tmdb_id    = excluded.tmdb_id,
                    updated_at = datetime('now')
            """, (e["title"], e["content_type"], e.get("poster_url",""), e.get("tmdb_id")))
        conn.commit()
    finally:
        conn.close()


def get_search_cache(cache_key: str) -> list | None:
    """
    Recupera risultati ricerca dalla cache DB.
    cache_key = hash(sorted seed titles + content_type).
    Valida per 24 ore.
    """
    conn = get_connection()
    try:
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS search_cache (
                cache_key  TEXT PRIMARY KEY,
                results    TEXT NOT NULL,
                created_at TEXT DEFAULT (datetime('now'))
            )
        """)
        conn.commit()
        cur.execute("""
            SELECT results FROM search_cache
            WHERE cache_key = ?
              AND created_at >= datetime('now', '-24 hours')
        """, (cache_key,))
        row = cur.fetchone()
    finally:
        conn.close()
    if row:
        import json
        return json.loads(row["results"])
    return None


def save_search_cache(cache_key: str, results: list):
    """Salva risultati ricerca in cache DB."""
    import json
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS search_cache (
                cache_key TEXT PRIMARY KEY,
                results TEXT NOT NULL,
                created_at TEXT DEFAULT (datetime('now'))
            )
        """)
        cur.execute("""
            INSERT INTO search_cache (cache_key, results)
            VALUES (?, ?)
            ON CONFLICT(cache_key) DO UPDATE SET
                results    = excluded.results,
                created_at = datetime('now')
        """, (cache_key, json.dumps(results, ensure_ascii=False)))
        conn.commit()
    finally:
        conn.close()




# ─── Recommendation feedback (qualità lista algoritmo) ──────────────────────
def save_recommendation_feedback(rating, session_id=None, user_id=None,
                                 seed_titles=None, recommended_titles=None,
                                 complaint_buttons=None, free_text=None):
    """
    Salva una valutazione (1-10) dell'utente sulla qualità della lista di
    consigli prodotta dall'algoritmo, dal microform su results.html.
    Funziona anche per anonimi (chiave = session_id; user_id solo se loggato).
    Le liste (seed/recommended/complaint) vengono serializzate in JSON.
    Restituisce l'id della riga inserita.
    """
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("""
            INSERT INTO recommendation_feedback
                (session_id, user_id, rating, seed_titles, recommended_titles,
                 complaint_buttons, free_text)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """, (
            session_id,
            user_id,
            int(rating),
            json.dumps(seed_titles or [], ensure_ascii=False),
            json.dumps(recommended_titles or [], ensure_ascii=False),
            json.dumps(complaint_buttons or [], ensure_ascii=False),
            (free_text or "").strip() or None,
        ))
        conn.commit()
        return cur.lastrowid
    finally:
        conn.close()


def get_recommendation_feedback_stats(limit_comments=50):
    """
    Aggregati per la dashboard admin /admin/feedback-stats.
    Ritorna dict con: totale risposte, media voto, distribuzione per fascia
    (1-5 / 6-7 / 8-10) e per singolo voto (1-10), frequenza dei bottoni
    quick-select, e ultimi commenti liberi.
    NB metodologico: selection bias (rispondono i molto contenti/delusi);
    non interpretare le medie sotto le 30 risposte.
    """
    conn = get_connection()
    try:
        cur = conn.cursor()

        cur.execute("SELECT COUNT(*) AS n, AVG(rating) AS avg_rating "
                    "FROM recommendation_feedback")
        row = cur.fetchone()
        total = row["n"] or 0
        avg_rating = round(row["avg_rating"], 2) if row["avg_rating"] is not None else None

        cur.execute("""
            SELECT
                SUM(CASE WHEN rating BETWEEN 1 AND 5  THEN 1 ELSE 0 END) AS neg,
                SUM(CASE WHEN rating BETWEEN 6 AND 7  THEN 1 ELSE 0 END) AS mid,
                SUM(CASE WHEN rating BETWEEN 8 AND 10 THEN 1 ELSE 0 END) AS pos
            FROM recommendation_feedback
        """)
        b = cur.fetchone()
        buckets = {
            "negativi_1_5":  b["neg"] or 0,
            "medi_6_7":      b["mid"] or 0,
            "positivi_8_10": b["pos"] or 0,
        }

        cur.execute("SELECT rating, COUNT(*) AS n FROM recommendation_feedback "
                    "GROUP BY rating")
        per_rating = {r["rating"]: r["n"] for r in cur.fetchall()}
        distribution = {i: per_rating.get(i, 0) for i in range(1, 11)}

        cur.execute("SELECT complaint_buttons FROM recommendation_feedback "
                    "WHERE complaint_buttons IS NOT NULL")
        complaint_counts = {}
        for r in cur.fetchall():
            try:
                for btn in json.loads(r["complaint_buttons"] or "[]"):
                    complaint_counts[btn] = complaint_counts.get(btn, 0) + 1
            except (ValueError, TypeError):
                continue

        cur.execute("""
            SELECT rating, free_text, created_at
            FROM recommendation_feedback
            WHERE free_text IS NOT NULL AND TRIM(free_text) != ''
            ORDER BY created_at DESC
            LIMIT ?
        """, (int(limit_comments),))
        comments = [
            {"rating": r["rating"], "text": r["free_text"], "created_at": r["created_at"]}
            for r in cur.fetchall()
        ]
    finally:
        conn.close()

    return {
        "total": total,
        "avg_rating": avg_rating,
        "buckets": buckets,
        "distribution": distribution,
        "complaint_counts": dict(sorted(complaint_counts.items(), key=lambda x: -x[1])),
        "recent_comments": comments,
    }


# ═══════════════════════════════════════════════════════════════════════════
# Coda di pubblicazione social
#
# ⚠️ PERCHE' UNA CODA E NON UN CRON SUL PC. Instagram non sa programmare un
# post: l'API pubblica nell'istante in cui la chiami. Se l'orologio stesse sul
# PC di Marco e il PC fosse spento alle 18, su Instagram non uscirebbe niente.
# Qui le righe aspettano su Render, che e' sempre acceso.
#
# ⚠️ DOVE STANNO I MEDIA. Nella stessa cartella del database, non in /tmp. Il
# database vive su un disco che sopravvive ai riavvii (altrimenti a ogni
# deploy si perderebbero gli utenti), quindi mettendo i media accanto a lui
# ereditano la stessa durata senza dover sapere dove quel disco e' montato.
# Un contenuto montato oggi e programmato per domani si ritrova tutto al suo
# posto anche se Render riavvia nel mezzo.
# ═══════════════════════════════════════════════════════════════════════════

def init_coda_social():
    """Crea la tabella della coda. Idempotente."""
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS coda_social (
                id             INTEGER PRIMARY KEY AUTOINCREMENT,
                creato_il      TEXT NOT NULL,
                pubblicare_il  TEXT NOT NULL,
                formato        TEXT NOT NULL,
                piattaforme    TEXT NOT NULL,
                didascalia     TEXT NOT NULL,
                media          TEXT NOT NULL,
                stato          TEXT NOT NULL DEFAULT 'in_attesa',
                tentativi      INTEGER NOT NULL DEFAULT 0,
                ultimo_errore  TEXT,
                risultato      TEXT,
                aggiornato_il  TEXT
            )
        """)
        # L'indice che serve davvero: il worker chiede "cosa e' scaduto e
        # ancora in attesa" una volta al minuto, per sempre.
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_coda_stato_quando
            ON coda_social (stato, pubblicare_il)
        """)
        conn.commit()
    finally:
        conn.close()


def accoda_post(pubblicare_il: str, formato: str, piattaforme: str,
                didascalia: str, media_json: str, extra_json: str = "",
                stato: str = "in_attesa") -> int:
    """
    Mette un contenuto in coda. pubblicare_il e' ISO UTC.

    stato: 'in_attesa' esce da solo all'ora prevista, 'da_approvare' no.

    ⚠️ Il worker cerca solo 'in_attesa'. Quindi una riga 'da_approvare' non
    puo' uscire per sbaglio: non e' una regola scritta da qualche parte che
    si puo' dimenticare di applicare, e' il fatto che la query non la vede.

    extra_json porta i dettagli che valgono per UNA sola piattaforma — il
    titolo di YouTube, per esempio, che su Instagram non esiste. Sta in un
    campo JSON e non in una colonna per non dover migrare la tabella ogni
    volta che una piattaforma chiede un campo in piu'.
    """
    from datetime import datetime as _dt, timezone as _tz
    aggiungi_colonna_extra_coda()
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("""
            INSERT INTO coda_social
                (creato_il, pubblicare_il, formato, piattaforme, didascalia,
                 media, extra, stato)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, (_dt.now(_tz.utc).replace(tzinfo=None).isoformat(timespec="seconds"), pubblicare_il,
              formato, piattaforme, didascalia, media_json, extra_json or None,
              stato))
        conn.commit()
        return cur.lastrowid
    finally:
        conn.close()


def prendi_post_da_pubblicare(adesso_iso: str, max_tentativi: int = 3):
    """
    Prende UNA riga scaduta e la marca 'in_corso', in modo atomico.

    ⚠️ LA CLAUSOLA "AND stato='in_attesa'" NELL'UPDATE E' IL PUNTO DI TUTTO.
    Il peggio che puo' capitare a una coda di pubblicazione non e' saltare un
    post: e' pubblicarlo DUE VOLTE. Leggere la riga e poi aggiornarla in due
    passi lascia una finestra in cui due esecuzioni prendono la stessa riga.
    Aggiornando con quella condizione, solo una delle due vede rowcount=1 e
    procede; l'altra trova 0 e lascia perdere.
    """
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT * FROM coda_social
            WHERE stato = 'in_attesa'
              AND pubblicare_il <= ?
              AND tentativi < ?
            ORDER BY pubblicare_il ASC
            LIMIT 1
        """, (adesso_iso, max_tentativi))
        riga = cur.fetchone()
        if not riga:
            return None

        cur.execute("""
            UPDATE coda_social
               SET stato = 'in_corso', aggiornato_il = ?
             WHERE id = ? AND stato = 'in_attesa'
        """, (adesso_iso, riga["id"]))
        conn.commit()
        if cur.rowcount != 1:
            # Qualcun altro l'ha presa nel frattempo.
            return None
        return dict(riga)
    finally:
        conn.close()


def chiudi_post(post_id: int, esito: str, risultato: str = "",
                errore: str = "") -> None:
    """esito: 'pubblicato' oppure 'errore'."""
    from datetime import datetime as _dt, timezone as _tz
    conn = get_connection()
    try:
        cur = conn.cursor()
        if esito == "errore":
            # ⚠️ Torna 'in_attesa', non resta 'in_corso': altrimenti un errore
            # di rete passeggero bloccherebbe la riga per sempre. Il contatore
            # dei tentativi e' cio' che impedisce il ciclo infinito.
            cur.execute("""
                UPDATE coda_social
                   SET stato = 'in_attesa', tentativi = tentativi + 1,
                       ultimo_errore = ?, aggiornato_il = ?
                 WHERE id = ?
            """, (errore[:500], _dt.now(_tz.utc).replace(tzinfo=None).isoformat(timespec="seconds"), post_id))
        else:
            cur.execute("""
                UPDATE coda_social
                   SET stato = 'pubblicato', risultato = ?, aggiornato_il = ?
                 WHERE id = ?
            """, (risultato, _dt.now(_tz.utc).replace(tzinfo=None).isoformat(timespec="seconds"), post_id))
        conn.commit()
    finally:
        conn.close()


def lista_coda(limite: int = 50):
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT id, creato_il, pubblicare_il, formato, piattaforme,
                   stato, tentativi, ultimo_errore, risultato,
                   substr(didascalia, 1, 80) AS anteprima
              FROM coda_social
             ORDER BY pubblicare_il DESC
             LIMIT ?
        """, (limite,))
        return [dict(r) for r in cur.fetchall()]
    finally:
        conn.close()


def media_ancora_in_uso():
    """
    I nomi dei file citati da righe non ancora concluse.

    ⚠️ Serve alla pulizia automatica: senza, lo spazzino cancellerebbe il
    video di un post programmato per domani, e domani il post fallirebbe
    senza che niente faccia pensare allo spazzino.
    """
    import json as _json
    conn = get_connection()
    try:
        cur = conn.cursor()
        # ⚠️ 'da_approvare' sta in questa lista e non e' un dettaglio: una
        # riga in attesa del tuo ok puo' restarci giorni, molto piu' a lungo
        # di una programmata. Senza, lo spazzino le cancellerebbe il video
        # mentre aspetta, e l'approvazione fallirebbe con "il file non c'e'
        # piu'" senza che niente faccia pensare alla pulizia.
        cur.execute("SELECT media FROM coda_social "
                    "WHERE stato IN ('in_attesa','in_corso','da_approvare')")
        fuori = set()
        for r in cur.fetchall():
            try:
                for n in _json.loads(r["media"]):
                    fuori.add(n)
            except Exception:
                pass
        return fuori
    finally:
        conn.close()


def annulla_post(post_id: int) -> bool:
    """
    Toglie dalla coda un post non ancora uscito.

    ⚠️ Solo se e' ancora 'in_attesa'. Una riga 'in_corso' e' gia' in mano al
    worker, che magari ha appena creato il contenitore su Instagram: marcarla
    annullata non fermerebbe niente e lascerebbe il database a raccontare una
    cosa diversa da quella successa. Chi chiama riceve False e sa che e'
    tardi.
    """
    from datetime import datetime as _dt, timezone as _tz
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("""
            UPDATE coda_social
               SET stato = 'annullato', aggiornato_il = ?
             WHERE id = ? AND stato IN ('in_attesa', 'da_approvare')
        """, (_dt.now(_tz.utc).replace(tzinfo=None).isoformat(timespec="seconds"),
              post_id))
        conn.commit()
        return cur.rowcount == 1
    finally:
        conn.close()


# ═══════════════════════════════════════════════════════════════════════════
# Token di TikTok
#
# ⚠️ UNA RIGA SOLA, e il CHECK (id = 1) lo impone al database invece che alla
# disciplina di chi scrive il codice. L'account e' uno; due righe qui
# significherebbero non sapere quale token e' quello buono.
#
# ⚠️ IL REFRESH TOKEN RUOTA. La risposta di TikTok puo' contenere un refresh
# token DIVERSO da quello inviato, e in quel caso il vecchio smette di valere.
# Se si salva solo l'access token, il giorno dopo il rinnovo fallisce e la
# pubblicazione si ferma — con un errore che parla di autorizzazione e fa
# cercare il problema fra i permessi, dove non c'e'. Si salva sempre tutto.
# ═══════════════════════════════════════════════════════════════════════════

def init_tiktok_token():
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS tiktok_token (
                id             INTEGER PRIMARY KEY CHECK (id = 1),
                open_id        TEXT,
                access_token   TEXT NOT NULL,
                refresh_token  TEXT NOT NULL,
                scade_il       TEXT NOT NULL,
                aggiornato_il  TEXT NOT NULL
            )
        """)
        conn.commit()
    finally:
        conn.close()


def salva_token_tiktok(open_id: str, access_token: str, refresh_token: str,
                       scade_il: str) -> None:
    from datetime import datetime as _dt, timezone as _tz
    init_tiktok_token()
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("""
            INSERT INTO tiktok_token
                (id, open_id, access_token, refresh_token, scade_il, aggiornato_il)
            VALUES (1, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
                open_id = excluded.open_id,
                access_token = excluded.access_token,
                refresh_token = excluded.refresh_token,
                scade_il = excluded.scade_il,
                aggiornato_il = excluded.aggiornato_il
        """, (open_id, access_token, refresh_token, scade_il,
              _dt.now(_tz.utc).replace(tzinfo=None).isoformat(timespec="seconds")))
        conn.commit()
    finally:
        conn.close()


def leggi_token_tiktok():
    init_tiktok_token()
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT * FROM tiktok_token WHERE id = 1")
        r = cur.fetchone()
        return dict(r) if r else None
    finally:
        conn.close()


# ═══════════════════════════════════════════════════════════════════════════
# Token delle piattaforme social (generico)
#
# ⚠️ Generico, al contrario di tiktok_token che e' nato specifico. Quella
# tabella resta dov'e' perche' e' gia' in produzione e funziona, e una
# migrazione per eleganza e' un rischio senza guadagno. Da YouTube in poi si
# usa questa: la piattaforma e' la chiave, e aggiungerne una non richiede piu'
# codice nuovo nel database.
# ═══════════════════════════════════════════════════════════════════════════

def init_token_social():
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS token_social (
                piattaforma    TEXT PRIMARY KEY,
                access_token   TEXT NOT NULL,
                refresh_token  TEXT NOT NULL,
                scade_il       TEXT NOT NULL,
                extra          TEXT,
                aggiornato_il  TEXT NOT NULL
            )
        """)
        conn.commit()
    finally:
        conn.close()


def salva_token_social(piattaforma: str, access_token: str, refresh_token: str,
                       scade_il: str, extra: str = "") -> None:
    from datetime import datetime as _dt, timezone as _tz
    init_token_social()
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("""
            INSERT INTO token_social
                (piattaforma, access_token, refresh_token, scade_il, extra, aggiornato_il)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(piattaforma) DO UPDATE SET
                access_token = excluded.access_token,
                refresh_token = excluded.refresh_token,
                scade_il = excluded.scade_il,
                extra = excluded.extra,
                aggiornato_il = excluded.aggiornato_il
        """, (piattaforma, access_token, refresh_token, scade_il, extra,
              _dt.now(_tz.utc).replace(tzinfo=None).isoformat(timespec="seconds")))
        conn.commit()
    finally:
        conn.close()


def leggi_token_social(piattaforma: str):
    init_token_social()
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT * FROM token_social WHERE piattaforma = ?", (piattaforma,))
        r = cur.fetchone()
        return dict(r) if r else None
    finally:
        conn.close()


def aggiungi_colonna_extra_coda():
    """
    Aggiunge coda_social.extra se manca.

    ⚠️ SQLite non ha "ADD COLUMN IF NOT EXISTS": si guarda prima com'e' fatta
    la tabella. Serve a portare dettagli che riguardano una sola piattaforma —
    il titolo di YouTube, per esempio — senza aggiungere una colonna per ogni
    campo che servira' in futuro.
    """
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("PRAGMA table_info(coda_social)")
        colonne = {r[1] for r in cur.fetchall()}
        if colonne and "extra" not in colonne:
            cur.execute("ALTER TABLE coda_social ADD COLUMN extra TEXT")
            conn.commit()
    finally:
        conn.close()


# ═══════════════════════════════════════════════════════════════════════════
# Approvazione settimanale
# ═══════════════════════════════════════════════════════════════════════════

def lista_da_approvare():
    """Le righe in attesa del tuo ok, in ordine di uscita prevista."""
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT * FROM coda_social
             WHERE stato = 'da_approvare'
             ORDER BY pubblicare_il ASC
        """)
        return [dict(r) for r in cur.fetchall()]
    finally:
        conn.close()


def approva_post(post_id: int, pubblicare_il: str = "") -> bool:
    """
    Da 'da_approvare' a 'in_attesa', eventualmente con un orario nuovo.

    ⚠️ La condizione sullo stato c'e' per lo stesso motivo del claim atomico:
    due click sul pulsante di approvazione, o la pagina riaperta e rinviata,
    non devono poter riportare 'in_attesa' una riga gia' pubblicata o gia'
    scartata. Qui l'unica transizione ammessa e' da 'da_approvare'.
    """
    from datetime import datetime as _dt, timezone as _tz
    conn = get_connection()
    try:
        cur = conn.cursor()
        adesso = _dt.now(_tz.utc).replace(tzinfo=None).isoformat(timespec="seconds")
        if pubblicare_il:
            cur.execute("""
                UPDATE coda_social
                   SET stato = 'in_attesa', pubblicare_il = ?, aggiornato_il = ?
                 WHERE id = ? AND stato = 'da_approvare'
            """, (pubblicare_il, adesso, post_id))
        else:
            cur.execute("""
                UPDATE coda_social
                   SET stato = 'in_attesa', aggiornato_il = ?
                 WHERE id = ? AND stato = 'da_approvare'
            """, (adesso, post_id))
        conn.commit()
        return cur.rowcount == 1
    finally:
        conn.close()


def riprova_post(post_id: int, pubblicare_il: str) -> bool:
    """
    Rimette in coda una riga fallita, azzerando i tentativi.

    ⚠️ Solo da 'in_attesa' o 'errore': una riga gia' pubblicata non si
    "riprova", si ripubblicherebbe. E una annullata l'hai scartata tu.
    """
    from datetime import datetime as _dt, timezone as _tz
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("""
            UPDATE coda_social
               SET stato = 'in_attesa', tentativi = 0, ultimo_errore = NULL,
                   pubblicare_il = ?, aggiornato_il = ?
             WHERE id = ? AND stato IN ('in_attesa', 'errore')
        """, (pubblicare_il,
              _dt.now(_tz.utc).replace(tzinfo=None).isoformat(timespec="seconds"),
              post_id))
        conn.commit()
        return cur.rowcount == 1
    finally:
        conn.close()
