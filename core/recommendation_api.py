import os
import sqlite3
import re
import requests
from collections import defaultdict, Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Optional
from core.explainability import enrich_with_explanations
from core.tmdb_cache import cached_call

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

CANDIDATE_DB_PATHS = [
    os.path.join(BASE_DIR, "db", "cosaguardo.db"),
    os.path.join(BASE_DIR, "cosaguardo", "db", "cosaguardo.db"),
    os.path.join(os.getcwd(), "db", "cosaguardo.db"),
    os.path.join(os.getcwd(), "cosaguardo", "db", "cosaguardo.db"),
]

DB_PATH = next((p for p in CANDIDATE_DB_PATHS if os.path.exists(p)), CANDIDATE_DB_PATHS[0])

if not os.path.exists(DB_PATH):
    raise RuntimeError(
        f"DB NON TROVATO. BASE_DIR={BASE_DIR} | CWD={os.getcwd()} | DB_PATH={DB_PATH}"
    )

def simple_similarity(a, b):
    score = 0

    # generi
    if set(a.get("genres", [])) & set(b.get("genres", [])):
        score += 1

    # keywords
    if set(a.get("keywords", [])) & set(b.get("keywords", [])):
        score += 1

    return score

def normalize_title(title: str) -> str:
    title = title.lower().strip()
    title = re.sub(r"\(\d{4}\)", "", title)
    title = re.sub(r"[^a-z0-9\s]", " ", title)
    title = re.sub(r"\s+", " ", title).strip()

    stop = {"the", "a", "an"}
    tokens = [t for t in title.split() if t not in stop]

    return " ".join(tokens)


def token_overlap(a: str, b: str) -> float:
    sa = set(normalize_title(a).split())
    sb = set(normalize_title(b).split())

    if not sa or not sb:
        return 0.0

    return len(sa & sb) / len(sa | sb)


def get_franchise_key(title: str) -> str:
    t = normalize_title(title)

    franchise_aliases = {
        "lord of the rings": "tolkien",
        "fellowship of the ring": "tolkien",
        "two towers": "tolkien",
        "return of the king": "tolkien",
        "hobbit": "tolkien",
        "il signore degli anelli": "tolkien",
        "lo hobbit": "tolkien",

        "harry potter": "wizarding_world",
        "fantastic beasts": "wizarding_world",
        "animali fantastici": "wizarding_world",

        "batman": "batman",
        "dark knight": "batman",

        "spider man": "spiderman",
        "amazing spider man": "spiderman",
        "spiderman": "spiderman",

        "superman": "superman",
        "man of steel": "superman",

        "pirates of the caribbean": "pirati_caraibi",
        "pirati dei caraibi": "pirati_caraibi",
        "maledizione della prima luna": "pirati_caraibi",
        "forziere fantasma": "pirati_caraibi",
        "ai confini del mondo": "pirati_caraibi",
        "oltre i confini": "pirati_caraibi",

        "avengers": "mcu_avengers",
        "infinity war": "mcu_avengers",
        "endgame": "mcu_avengers",
        "iron man": "mcu_iron_man",
        "captain america": "mcu_cap",
        "thor": "mcu_thor",
        "guardians of the galaxy": "mcu_guardians",
        "guardiani della galassia": "mcu_guardians",

        "fast and furious": "fast_furious",
        "fast furious": "fast_furious",
        "veloce e furioso": "fast_furious",

        "mission impossible": "mission_impossible",
        "mission impossibile": "mission_impossible",

        "star wars": "star_wars",
        "guerre stellari": "star_wars",
        "jedi": "star_wars",
        "sith": "star_wars",
        "mandalorian": "star_wars",

        "john wick": "john_wick",

        "matrix": "matrix",

        "indiana jones": "indiana_jones",

        "jurassic": "jurassic",

        "transformers": "transformers",

        "alien": "alien_franchise",
        "aliens": "alien_franchise",
        "prometheus": "alien_franchise",
        "covenant": "alien_franchise",

        "terminator": "terminator",

        "rocky": "rocky",
        "creed": "rocky",

        "oceans eleven": "oceans",
        "ocean eleven": "oceans",
        "ocean twelve": "oceans",
        "ocean thirteen": "oceans",
    }

    for pattern, key in franchise_aliases.items():
        if pattern in t:
            return key

    tokens = t.split()

    sequel_markers = {
        "2", "3", "4", "5",
        "ii", "iii", "iv", "v",
        "part", "chapter", "begins", "returns", "rises",
        "robin", "forever", "reload", "resurrections"
    }

    tokens = [tok for tok in tokens if tok not in sequel_markers]

    if not tokens:
        return ""

    return tokens[0]


def is_same_franchise(seed_title: str, candidate_title: str) -> bool:
    ns = normalize_title(seed_title)
    nc = normalize_title(candidate_title)

    if not ns or not nc:
        return False

    if ns in nc or nc in ns:
        return True

    if get_franchise_key(seed_title) == get_franchise_key(candidate_title):
        return True

    overlap = token_overlap(seed_title, candidate_title)
    if overlap >= 0.5:
        return True

    return False

def is_sequel(title: str) -> bool:
    t = normalize_title(title)

    sequel_markers = {
        "2", "3", "4", "5",
        "ii", "iii", "iv", "v",
        "part", "chapter",
        "returns", "rises", "begins",
        "reloaded", "resurrections",
        "again"
    }

    tokens = t.split()

    for tok in tokens:
        if tok in sequel_markers:
            return True

    return False


# Set delle chiavi-alias franchise "vere" restituite da get_franchise_key
# (per distinguerle dal fallback tokens[0], che è inaffidabile su titoli IT).
_KNOWN_FRANCHISE_KEYS = {
    "tolkien", "wizarding_world", "batman", "spiderman", "superman",
    "pirati_caraibi", "mcu_avengers", "mcu_iron_man", "mcu_cap", "mcu_thor",
    "mcu_guardians", "fast_furious", "mission_impossible", "star_wars",
    "john_wick", "matrix", "indiana_jones", "jurassic", "transformers",
    "alien_franchise", "terminator", "rocky", "oceans",
}

_SAGA_MARKERS = {
    "2", "3", "4", "5", "6", "7", "8", "9", "10",
    "ii", "iii", "iv", "v", "vi", "vii", "viii", "ix", "x",
    "parte", "part", "capitolo", "chapter",
}


def _saga_core(title: str) -> str:
    """Radice 'saga' di un titolo: toglie il sottotitolo dopo ':' / ' - ' e i
    marcatori di sequel finali (numeri, numeri romani, parte/part/capitolo/
    chapter). Così 'Il Padrino - Parte II', 'Il Padrino - Parte III' e
    'Il Padrino' collassano tutti su 'il padrino'; 'John Wick - Capitolo 4'
    su 'john wick'. Robusta sulla numerazione italiana (a differenza dei
    marker solo-inglesi di get_franchise_key/is_sequel)."""
    base = title or ""
    for sep in (":", " - ", " – "):
        if sep in base:
            base = base.split(sep)[0]
            break
    toks = normalize_title(base).split()
    while toks and toks[-1] in _SAGA_MARKERS:
        toks.pop()
    return " ".join(toks)


def _same_saga(a: str, b: str) -> bool:
    """True se due titoli appartengono alla stessa saga. Due vie:
    1) stesso alias franchise NOTO (gestisce saghe con titoli diversi:
       Avengers/Iron Man, Batman/Dark Knight);
    2) stessa radice dopo rimozione sottotitolo+marcatori (gestisce i sequel
       numerati con lo stesso titolo base). Niente match per sottostringa →
       nessun falso positivo su titoli corti tipo 'Her' vs 'Sherlock'."""
    ka, kb = get_franchise_key(a), get_franchise_key(b)
    if ka and ka == kb and ka in _KNOWN_FRANCHISE_KEYS:
        return True
    ca, cb = _saga_core(a), _saga_core(b)
    return bool(ca) and ca == cb and len(ca) >= 3


def get_connection():
    return sqlite3.connect(DB_PATH)

def build_movie_best_seed_title(rec):
    why_titles = rec.get("why_titles", [])
    if why_titles:
        return why_titles[0]
    return None


def build_movie_badge(rec):
    components = rec.get("components", {})

    collab = components.get("collab_score", 0)
    genre = components.get("genre_score", 0)
    tag = components.get("tag_score", 0)

    if collab >= genre and collab >= tag:
        return {"text": "🎯 Match forte", "type": "highlight"}

    if tag >= genre and tag >= collab:
        return {"text": "🧠 Più vicino ai tuoi gusti", "type": "mind"}

    if genre >= tag and genre >= collab:
        return {"text": "🎬 Stesso tipo di film", "type": "light"}

    return {"text": "✨ Consiglio", "type": "default"}


def build_movie_explanation(rec, index=0):
    best_seed_title = rec.get("best_seed_title")
    why_titles = rec.get("why_titles", [])
    components = rec.get("components", {})

    collab = components.get("collab_score", 0)
    genre = components.get("genre_score", 0)
    tag = components.get("tag_score", 0)

    if index == 0:
        return (
            "È il suggerimento più forte del gruppo: combina al meglio affinità, coerenza e potenziale interesse."
        )

    if why_titles:
        if len(why_titles) >= 2:
            return f"Unisce elementi di {why_titles[0]} e {why_titles[1]}, risultando molto coerente con i tuoi gusti."

        best_seed_title = why_titles[0]

        if collab >= genre and collab >= tag:
            return f"Se ti è piaciuto {best_seed_title}, questo è uno dei consigli più vicini alle tue scelte iniziali."

        if tag >= genre and tag >= collab:
            return f"Se ti è piaciuto {best_seed_title}, questo titolo richiama bene temi e atmosfera dei film che hai inserito."

        if genre >= tag and genre >= collab:
            return f"Se ti è piaciuto {best_seed_title}, questo resta molto coerente per stile e tipo di film."

        return f"Se ti è piaciuto {best_seed_title}, questo consiglio ha diversi elementi in comune con i tuoi input."

    return "Consigliato in base alla combinazione dei film che hai inserito."

def build_movie_ui_signals(rec):
    components = rec.get("components", {})

    avg_score = rec.get("avg_score", 0)
    genre_score = components.get("genre_score", 0)
    tag_score = components.get("tag_score", 0)
    collab_score = components.get("collab_score", 0)

    def level_label(value):
        if value >= 0.40:
            return "alto"
        if value >= 0.22:
            return "medio"
        return "basso"

    signals = []

    match_level = level_label(avg_score)
    signals.append({
        "icon": "🎯",
        "label": "Match",
        "value": match_level
    })

    if genre_score >= max(tag_score, collab_score):
        signals.append({
            "icon": "🎬",
            "label": "Genere",
            "value": "coerente" if genre_score >= 0.30 else "vicino"
        })
    elif tag_score >= max(genre_score, collab_score):
        signals.append({
            "icon": "🧠",
            "label": "Temi",
            "value": "simili" if tag_score >= 0.08 else "affini"
        })
    else:
        signals.append({
            "icon": "👥",
            "label": "Pubblico",
            "value": "simile" if collab_score >= 0.05 else "vicino"
        })

    if avg_score >= 0.30:
        vibe_value = "forte"
    elif avg_score >= 0.22:
        vibe_value = "buona"
    else:
        vibe_value = "soft"

    signals.append({
        "icon": "✨",
        "label": "Vibe",
        "value": vibe_value
    })

    return signals[:3]

def find_movie_by_title(title_query: str):
    conn = get_connection()
    cursor = conn.cursor()

    normalized = title_query.strip()

    # 1. match esatto
    cursor.execute("""
    SELECT movielens_movie_id, title
    FROM titles
    WHERE LOWER(title) = LOWER(?)
    LIMIT 1
    """, (normalized,))
    row = cursor.fetchone()

    # 2. match parziale
    if not row:
        cursor.execute("""
        SELECT movielens_movie_id, title
        FROM titles
        WHERE LOWER(title) LIKE LOWER(?)
        ORDER BY LENGTH(title) ASC
        LIMIT 1
        """, (f"%{normalized}%",))
        row = cursor.fetchone()

    # 3. match senza articolo finale ", The"
    if not row and normalized.lower().startswith("the "):
        alt_title = normalized[4:] + ", The"
        cursor.execute("""
        SELECT movielens_movie_id, title
        FROM titles
        WHERE LOWER(title) = LOWER(?)
        LIMIT 1
        """, (alt_title,))
        row = cursor.fetchone()

    conn.close()

    if not row:
        return None

    movie_title = row[1]
    movie_genres = get_movie_genres(movie_title)

    return {
        "movie_id": row[0],
        "title": movie_title,
        "genres": movie_genres,
    }


def get_candidates_for_movie(source_movie_id: int, limit: int = 50):
    conn = get_connection()
    cursor = conn.cursor()

    cursor.execute("""
    SELECT
        tr.target_movie_id,
        t.title,
        tr.score_raw,
        tr.shared_users,
        tr.collab_score,
        tr.genre_score,
        tr.tag_score,
        tr.quality_score_norm,
        tr.content_score,
        tr.pop_penalty_norm
    FROM title_relations tr
    JOIN titles t
        ON tr.target_movie_id = t.movielens_movie_id
    WHERE tr.source_movie_id = ?
    ORDER BY tr.score_raw DESC
    LIMIT ?
    """, (source_movie_id, limit))

    rows = cursor.fetchall()
    conn.close()

    results = []
    for row in rows:
        results.append({
            "movie_id": row[0],
            "title": row[1],
            "score_raw": row[2],
            "shared_users": row[3],
            "collab_score": row[4],
            "genre_score": row[5],
            "tag_score": row[6],
            "quality_score_norm": row[7],
            "content_score": row[8],
            "pop_penalty_norm": row[9],
        })

    return results


def recommend_from_seed_ids(seed_ids: list[int], top_k: int = 20, per_seed_limit: int = 50):
    aggregated = defaultdict(lambda: {
        "movie_id": None,
        "title": None,
        "total_score": 0.0,
        "appearances": 0,
        "best_score": 0.0,
        "from_seed_ids": [],
        "components": {
            "score_raw": 0.0,
            "collab_score": 0.0,
            "genre_score": 0.0,
            "tag_score": 0.0,
            "quality_score_norm": 0.0,
            "content_score": 0.0,
            "pop_penalty_norm": 0.0,
        }
    })

    seed_ids_set = set(seed_ids)

    for seed_id in seed_ids:
        candidates = get_candidates_for_movie(seed_id, limit=per_seed_limit)

        for c in candidates:
            target_id = c["movie_id"]

            if target_id in seed_ids_set:
                continue

            item = aggregated[target_id]
            item["movie_id"] = target_id
            item["title"] = c["title"]
            item["total_score"] += c["score_raw"]
            item["appearances"] += 1
            item["best_score"] = max(item["best_score"], c["score_raw"])

            if seed_id not in item["from_seed_ids"]:
                item["from_seed_ids"].append(seed_id)

            item["components"]["score_raw"] += c["score_raw"]
            item["components"]["collab_score"] += c["collab_score"]
            item["components"]["genre_score"] += c["genre_score"]
            item["components"]["tag_score"] += c["tag_score"]
            item["components"]["quality_score_norm"] += c["quality_score_norm"]
            item["components"]["content_score"] += c["content_score"]
            item["components"]["pop_penalty_norm"] += c["pop_penalty_norm"]

    results = []
    for _, item in aggregated.items():
        appearances = item["appearances"]

        item["avg_score"] = item["total_score"] / appearances if appearances else 0.0

        for key in item["components"]:
            item["components"][key] = item["components"][key] / appearances if appearances else 0.0

        item["why_seed_ids"] = item["from_seed_ids"][:]

        results.append(item)

    results.sort(
        key=lambda x: (
            x["appearances"],
            x["avg_score"],
            x["best_score"]
        ),
        reverse=True
    )

    return results[:top_k]

def get_movie_release_year(title: str):
    if not TMDB_API_KEY:
        return 0

    try:
        url = "https://api.themoviedb.org/3/search/movie"
        params = {
            "api_key": TMDB_API_KEY,
            "query": title,
            "language": "it-IT"
        }

        response = requests.get(url, params=params, timeout=5)
        data = response.json()

        if data.get("results"):
            first = data["results"][0]
            release_date = first.get("release_date")

            if release_date and len(release_date) >= 4:
                return int(release_date[:4])

    except Exception:
        return 0

    return 0

# ════════════════════════════════════════════════════════════════════════
# MOTORE FILM v2 — TMDb primario (revisione algoritmo 12/06)
# Prima: l'unica fonte candidati era il grafo locale MovieLens (9.742 film,
# fermo al ~2018, zero serie) → copertura insufficiente e similarità per
# co-visione, non per tema → fallback "a caso" e seed risolti sul film
# sbagliato (es. "Joker" → "Batman Beyond: Return of the Joker").
# Adesso rispecchiamo il lato serie (già TMDb-primario): risolviamo il seed
# sul film TMDb corretto, prendiamo candidati da /similar + /recommendations
# e li ordiniamo per sovrapposizione di KEYWORD/temi con il profilo dei seed.
# Output identico a prima ({resolved_seeds, missing_titles, recommendations})
# e stessi campi per-card, così main.py/results.html restano invariati.
# (MovieLens potrà rientrare come segnale BONUS in uno step successivo.)
# ════════════════════════════════════════════════════════════════════════

def get_similar_movies_rich(tmdb_id: int, limit: int = 12):
    """Film simili (/movie/{id}/similar) con campi ricchi. Mirror di get_similar_tv."""
    if not tmdb_id or not TMDB_API_KEY:
        return []
    cache_key = f"movie:similar_rich:{tmdb_id}:{limit}"

    def _build():
        try:
            r = requests.get(
                f"https://api.themoviedb.org/3/movie/{tmdb_id}/similar",
                params={"api_key": TMDB_API_KEY, "language": "it-IT"},
                timeout=5,
            )
            out = []
            for item in r.json().get("results", [])[:limit]:
                if _is_adult_content(item):
                    continue
                title = pick_readable_title(item, "movie")
                if not title:
                    continue
                out.append({
                    "tmdb_id": item.get("id"),
                    "title": title,
                    "poster_path": item.get("poster_path"),
                    "overview": item.get("overview"),
                    "vote_average": item.get("vote_average", 0),
                    "popularity": item.get("popularity", 0),
                    "genres": item.get("genre_ids", []),
                    "original_language": item.get("original_language"),
                    "source_type": "similar",
                })
            return out
        except Exception:
            return []

    return cached_call(cache_key, _build)


def get_recommended_movies(tmdb_id: int, limit: int = 12):
    """Film consigliati (/movie/{id}/recommendations). Mirror di get_recommended_tv."""
    if not tmdb_id or not TMDB_API_KEY:
        return []
    cache_key = f"movie:recommended:{tmdb_id}:{limit}"

    def _build():
        try:
            r = requests.get(
                f"https://api.themoviedb.org/3/movie/{tmdb_id}/recommendations",
                params={"api_key": TMDB_API_KEY, "language": "it-IT"},
                timeout=5,
            )
            out = []
            for item in r.json().get("results", [])[:limit]:
                if _is_adult_content(item):
                    continue
                title = pick_readable_title(item, "movie")
                if not title:
                    continue
                out.append({
                    "tmdb_id": item.get("id"),
                    "title": title,
                    "poster_path": item.get("poster_path"),
                    "overview": item.get("overview"),
                    "vote_average": item.get("vote_average", 0),
                    "popularity": item.get("popularity", 0),
                    "genres": item.get("genre_ids", []),
                    "original_language": item.get("original_language"),
                    "source_type": "recommended",
                })
            return out
        except Exception:
            return []

    return cached_call(cache_key, _build)


def get_movie_keywords_by_tmdb(tmdb_id: int):
    """Keywords TMDb di un film per tmdb_id (lista di stringhe minuscole).
    L'endpoint film usa data['keywords'] (le serie usano data['results'])."""
    if not tmdb_id or not TMDB_API_KEY:
        return []
    cache_key = f"movie:keywords_by_tmdbid:{tmdb_id}"

    def _build():
        try:
            r = requests.get(
                f"https://api.themoviedb.org/3/movie/{tmdb_id}/keywords",
                params={"api_key": TMDB_API_KEY},
                timeout=5,
            )
            return [
                k["name"].strip().lower()
                for k in r.json().get("keywords", [])
                if k.get("name")
            ]
        except Exception:
            return []

    return cached_call(cache_key, _build)


def _resolve_movie_seed(title: str):
    """Risolve un titolo sul film TMDb corretto (il più rilevante) e ne
    recupera generi (ids) + keywords. Sostituisce il vecchio match sul DB
    locale MovieLens, che sbagliava film (Joker → cartone)."""
    match = get_movie_tmdb_match(title)
    if not match or not match.get("tmdb_id"):
        return None
    tmdb_id = match["tmdb_id"]
    return {
        "tmdb_id": tmdb_id,
        "title": match.get("title") or title,
        "original_title": match.get("original_title") or match.get("title") or title,
        "genres": match.get("genre_ids", []),          # IDS (per overlap/scoring)
        "keywords": get_movie_keywords_by_tmdb(tmdb_id),
    }


_MOVIE_EXCLUDED_GENRES = {99, 10770}  # Documentario, Film TV


def _movie_has_excluded_genres(genre_ids):
    return any(g in _MOVIE_EXCLUDED_GENRES for g in (genre_ids or []))


def recommend_from_seed_titles(seed_titles: list[str], top_k: int = 10, per_seed_limit: int = 30):
    """
    Motore film TMDb-primario (mirror del lato serie). Stesso contratto di
    prima: {resolved_seeds, missing_titles, recommendations}. per_seed_limit
    è mantenuto per compatibilità di firma (non più usato).
    """
    # Helper di scoring/spiegazione condivisi col lato serie (import lazy
    # per evitare qualunque import circolare).
    from core.recommendation_tv import (
        build_seed_keyword_profile,
        keyword_overlap_score,
        get_top_matching_seeds,
        is_franchise_duplicate,
        tokenize_title,
        translate_keywords,
    )

    resolved_seeds = []
    missing_titles = []

    # ── FASE 1 — risoluzione seed via TMDb (+ keywords), in parallelo ──
    with ThreadPoolExecutor(max_workers=8) as ex:
        seed_results = list(ex.map(lambda t: (t, _resolve_movie_seed(t)), seed_titles))

    seed_ids = set()
    seed_titles_clean = []
    seed_title_keys = set()
    seed_genres = []

    for orig_title, seed in seed_results:
        if not seed:
            missing_titles.append(orig_title)
            continue
        resolved_seeds.append(seed)
        seed_ids.add(seed["tmdb_id"])
        seed_titles_clean.append(seed.get("title", ""))
        seed_titles_clean.append(seed.get("original_title", ""))
        seed_genres.extend(seed.get("genres", []))
        seed_title_keys.add((seed.get("title") or "").lower().strip())
        seed_title_keys.add((seed.get("original_title") or "").lower().strip())

    if not resolved_seeds:
        return {"resolved_seeds": [], "missing_titles": missing_titles, "recommendations": []}

    single_seed = len(resolved_seeds) == 1

    # ── FASE 2 — candidati da /similar + /recommendations di ogni seed ──
    def _fetch_seed_candidates(seed):
        sim = get_similar_movies_rich(seed["tmdb_id"], limit=12)
        rec = get_recommended_movies(seed["tmdb_id"], limit=12)
        return (seed, sim + rec)

    with ThreadPoolExecutor(max_workers=8) as ex:
        candidate_batches = list(ex.map(_fetch_seed_candidates, resolved_seeds))

    seed_titles_clean_lower = {(t or "").lower().strip() for t in seed_titles_clean}
    candidates_to_process = []
    unique_keyword_ids = set()

    for seed, combined in candidate_batches:
        for c in combined:
            cid = c.get("tmdb_id")
            ctitle = (c.get("title") or "").strip()
            if not ctitle or cid in seed_ids:
                continue
            ckey = ctitle.lower()
            if ckey in seed_titles_clean_lower or ckey in seed_title_keys:
                continue
            if any(tokenize_title(ctitle) == tokenize_title(st) for st in seed_titles_clean):
                continue
            if is_franchise_duplicate(ctitle, seed_titles_clean):
                continue
            # Sequel/saga del seed stesso (es. seed 'Il Padrino' → scarta
            # 'Il Padrino - Parte II/III'): chi cerca un film conosce già i
            # suoi seguiti. Rilevazione robusta sulla numerazione IT.
            if any(_same_saga(ctitle, st) for st in seed_titles_clean):
                continue
            if _movie_has_excluded_genres(c.get("genres", [])):
                continue
            # NB: niente filtro rigido di lingua (a differenza del lato serie):
            # per seed stranieri (Parasite, Amélie) i simili sono spesso esteri
            # e un filtro en/it li azzererebbe. pick_readable_title (già nei
            # fetcher) scarta i titoli non-latini illeggibili; voto/popolarità
            # fanno emergere i titoli rilevanti per il pubblico italiano.
            candidates_to_process.append((seed, c))
            unique_keyword_ids.add(cid)

    # keywords per tutti i candidati unici, in parallelo
    keywords_map = {}
    if unique_keyword_ids:
        with ThreadPoolExecutor(max_workers=12) as ex:
            futs = [ex.submit(lambda i: (i, get_movie_keywords_by_tmdb(i)), cid)
                    for cid in unique_keyword_ids]
            for fut in as_completed(futs):
                try:
                    cid, kws = fut.result()
                    keywords_map[cid] = kws
                except Exception:
                    pass

    # aggregazione candidati (traccia matched_seed_titles → idea X/Y)
    all_candidates = {}
    for seed, c in candidates_to_process:
        cid = c.get("tmdb_id")
        ctitle = (c.get("title") or "").strip()
        ckey = ctitle.lower()
        if ckey not in all_candidates:
            all_candidates[ckey] = {
                "tmdb_id": cid,
                "title": ctitle,
                "poster_path": c.get("poster_path"),
                "overview": c.get("overview"),
                "vote_sum": c.get("vote_average", 0),
                "pop_sum": c.get("popularity", 0),
                "appearances": 1,
                "similar_hits": 1 if c.get("source_type") == "similar" else 0,
                "recommended_hits": 1 if c.get("source_type") == "recommended" else 0,
                "genres": c.get("genres", []),
                "keywords": keywords_map.get(cid, []),
                "matched_seed_ids": {seed["tmdb_id"]},
                "matched_seed_titles": {seed.get("title", "")},
            }
        else:
            a = all_candidates[ckey]
            a["vote_sum"] += c.get("vote_average", 0)
            a["pop_sum"] += c.get("popularity", 0)
            a["appearances"] += 1
            a["matched_seed_ids"].add(seed["tmdb_id"])
            a["matched_seed_titles"].add(seed.get("title", ""))
            if c.get("source_type") == "similar":
                a["similar_hits"] += 1
            if c.get("source_type") == "recommended":
                a["recommended_hits"] += 1

    # ── SCORING (mirror lato serie; soglie un filo più morbide perché i
    #    film hanno spesso meno keyword delle serie) ──
    seed_keyword_profile = build_seed_keyword_profile(resolved_seeds)
    genre_counts = Counter(seed_genres)
    top_genres = {g for g, n in genre_counts.items() if n >= 2}
    seed_genre_ids = set(seed_genres)

    scored = []
    for item in all_candidates.values():
        appearances = item["appearances"]
        avg_vote = item["vote_sum"] / appearances if appearances else 0
        avg_pop = item["pop_sum"] / appearances if appearances else 0
        seed_coverage = len(item["matched_seed_ids"])

        kw_score, matched_keywords = keyword_overlap_score(
            item.get("keywords", []), seed_keyword_profile
        )

        # I candidati arrivano già da /similar o /recommendations del seed:
        # sono rilevanti per costruzione. kw_score serve a ORDINARE (premia
        # l'affinità tematica), NON a escludere — così i match di un solo seed
        # (simili a X ma non a Y, e viceversa) restano visibili, ordinati sotto
        # quelli che somigliano a entrambi. È la logica "più simili a X / a Y".

        if seed_coverage >= 3:
            multi_seed_bonus = 8
        elif seed_coverage == 2:
            multi_seed_bonus = 4
        else:
            multi_seed_bonus = 0 if single_seed else -1

        genre_bonus = 3 if (top_genres and any(g in top_genres for g in item.get("genres", []))) else 0

        final_score = (
            appearances * 1.0
            + multi_seed_bonus
            + genre_bonus
            + item["recommended_hits"] * 1.5
            + item["similar_hits"] * 1.0
            + avg_vote * 0.6
            + min(avg_pop, 100) * 0.04
            + kw_score * 14.0
        )
        if kw_score < 0.04:
            final_score *= 0.75
        elif kw_score > 0.30:
            final_score *= 1.25

        spin = sum(1 for w in ("origin", "origins", "prequel", "sequel")
                   if w in item["title"].lower())
        final_score -= spin * 2.0

        # ── Correzione "fuori tema" (equilibrato, chirurgica) ──
        cand_genres = set(item.get("genres", []))
        # Animazione/famiglia quando NESSUN seed lo è → forte penalità
        # (es. Toy Story / Il pianeta del tesoro con seed sci-fi adulti).
        _family_ids = {16, 10751}  # 16=Animazione, 10751=Family
        if (cand_genres & _family_ids) and not (seed_genre_ids & _family_ids):
            final_score *= 0.4
        # Taglia SOLO i palesemente fuori tema: keyword ~nulle E zero generi
        # in comune coi seed. Soglia bassa per non svuotare le liste.
        if kw_score < 0.02 and not (cand_genres & seed_genre_ids):
            continue

        if avg_vote < 6.0:
            final_score *= 0.9

        if final_score < 2.0:
            continue

        cand_genres = set(item.get("genres", []))
        genre_frac = (len(cand_genres & seed_genre_ids) / len(cand_genres)) if cand_genres else 0.0
        # mappa nei campi interni esistenti (badge/ui/explain invariati)
        item["avg_score"] = min(
            0.58,
            0.16 + kw_score * 1.1 + (0.12 if seed_coverage >= 2 else 0.0) + genre_frac * 0.10,
        )
        item["components"] = {
            "genre_score": round(genre_frac, 3),
            "tag_score": round(kw_score, 3),
            "collab_score": round(min(item["recommended_hits"] * 0.15, 0.45), 3),
            "quality_score_norm": round(min(avg_vote / 10.0, 1.0), 3),
        }
        item["_final_score"] = final_score
        item["matched_keywords_list"] = translate_keywords(matched_keywords)
        scored.append(item)

    scored.sort(key=lambda x: x["_final_score"], reverse=True)

    # Dedup saga: max 1 titolo per saga tra i consigli (evita Padrino II+III,
    # John Wick 2+3+4, ecc.). Teniamo il meglio piazzato di ogni saga.
    _saga_seen = set()
    _deduped = []
    for it in scored:
        core = _saga_core(it["title"])
        if core and len(core) >= 3:
            if core in _saga_seen:
                continue
            _saga_seen.add(core)
        _deduped.append(it)
    scored = _deduped[:top_k]

    # ── formattazione output (stessi campi dell'engine precedente) ──
    filtered = []
    for i, item in enumerate(scored):
        top_seeds = get_top_matching_seeds(item, resolved_seeds, top_n=2)
        if top_seeds:
            why_titles = [s.get("title", "") for s in top_seeds]
        else:
            why_titles = sorted(t for t in item["matched_seed_titles"] if t)
        why_titles = [t for t in why_titles if t][:2]

        rec = {
            "title": item["title"],
            "tmdb_id": item["tmdb_id"],
            "poster_path": item.get("poster_path"),
            "overview": item.get("overview"),
            "genres": movie_genre_ids_to_names(item.get("genres", [])),
            "components": item["components"],
            "avg_score": item["avg_score"],
            "why_titles": why_titles,
            "matched_keywords": item.get("matched_keywords_list", []),
        }
        rec["best_seed_title"] = build_movie_best_seed_title(rec)
        rec["matched_seed_titles"] = why_titles

        if i == 0:
            rec["badge"] = {"text": "⭐ Miglior match", "type": "top"}
        else:
            rec["badge"] = build_movie_badge(rec)

        rec["ui_signals"] = build_movie_ui_signals(rec)
        avg_score = rec["avg_score"]
        gs = rec["components"]["genre_score"]
        ts = rec["components"]["tag_score"]
        cs = rec["components"]["collab_score"]
        rec["match_score"] = round(min(9.8, 5.5 + avg_score * 8), 1)
        rec["genre_score_ui"] = round(min(9.7, 5.0 + gs * 4), 1)
        rec["vibe_score_ui"] = round(min(9.6, 5.0 + max(ts, cs) * 8), 1)

        filtered.append(rec)

    enrich_with_explanations(filtered)

    return {
        "resolved_seeds": resolved_seeds,
        "missing_titles": missing_titles,
        "recommendations": filtered,
    }


def search_movies(query: str, limit: int = 10):
    query = query.strip()
    if not query:
        return []

    conn = get_connection()
    cursor = conn.cursor()

    # 1) Ricerca diretta nel DB locale
    cursor.execute("""
    SELECT movielens_movie_id, title
    FROM titles
    WHERE LOWER(title) LIKE LOWER(?)
    ORDER BY LENGTH(title) ASC
    LIMIT ?
    """, (f"%{query}%", limit))

    rows = cursor.fetchall()

    results = []
    seen_titles = set()

    for row in rows:
        movie_id = row[0]
        title = row[1]

        display_title = get_tmdb_localized_title(title) or title

        results.append({
            "movie_id": movie_id,
            "title": title,
            "display_title": display_title
        })
        seen_titles.add(title.lower())

    # 2) Se i risultati sono pochi, prova anche TMDB con query italiana
    if len(results) < limit:
        tmdb_matches = search_tmdb_movies(query, limit=limit)

        for item in tmdb_matches:
            original_title = item.get("original_title")
            title_it = item.get("title_it")

            if not original_title:
                continue

            # Cerca il titolo originale nel DB locale
            cursor.execute("""
            SELECT movielens_movie_id, title
            FROM titles
            WHERE LOWER(title) = LOWER(?)
            LIMIT 1
            """, (original_title,))

            row = cursor.fetchone()

            # Se non lo trova in modo esatto, prova LIKE
            if not row:
                cursor.execute("""
                SELECT movielens_movie_id, title
                FROM titles
                WHERE LOWER(title) LIKE LOWER(?)
                ORDER BY LENGTH(title) ASC
                LIMIT 1
                """, (f"%{original_title}%",))
                row = cursor.fetchone()

            if not row:
                continue

            movie_id = row[0]
            db_title = row[1]

            if db_title.lower() in seen_titles:
                continue

            # Usa solo il titolo italiano se disponibile, senza AKA
            display_title = title_it if title_it else db_title

            results.append({
                "movie_id": movie_id,
                "title": db_title,
                "display_title": display_title
            })
            seen_titles.add(db_title.lower())

            if len(results) >= limit:
                break

    conn.close()
    return results


TMDB_API_KEY = os.getenv("TMDB_API_KEY")

def get_movie_tmdb_match(title: str):
    """Cerca un film su TMDB. Cached 24h memoria + 7gg DB."""
    if not TMDB_API_KEY or not title:
        return None
    cache_key = f"movie:tmdb_match:{title.strip().lower()}"
    return cached_call(cache_key, lambda: _get_movie_tmdb_match_uncached(title))


def _get_movie_tmdb_match_uncached(title: str):
    try:
        url = "https://api.themoviedb.org/3/search/movie"
        params = {
            "api_key": TMDB_API_KEY,
            "query": title,
            "language": "it-IT"
        }

        response = requests.get(url, params=params, timeout=5)
        data = response.json()

        results = data.get("results", [])
        if not results:
            return None

        first = results[0]

        return {
            "tmdb_id": first.get("id"),
            "title": first.get("title") or first.get("original_title") or title,
            "original_title": first.get("original_title") or first.get("title") or title,
            "overview": first.get("overview"),
            "genre_ids": first.get("genre_ids", []),
        }

    except Exception:
        return None


MOVIE_GENRE_NAMES = {
    28: "Action",
    12: "Adventure",
    16: "Animation",
    35: "Comedy",
    80: "Crime",
    99: "Documentary",
    18: "Drama",
    10751: "Family",
    14: "Fantasy",
    36: "History",
    27: "Horror",
    10402: "Music",
    9648: "Mystery",
    10749: "Romance",
    878: "Sci-Fi",
    10770: "TV Movie",
    53: "Thriller",
    10752: "War",
    37: "Western",
}


def movie_genre_ids_to_names(genre_ids):
    if not genre_ids:
        return []

    return [MOVIE_GENRE_NAMES[g] for g in genre_ids if g in MOVIE_GENRE_NAMES]


def get_movie_genres(title: str):
    match = get_movie_tmdb_match(title)
    if not match:
        return []

    return movie_genre_ids_to_names(match.get("genre_ids", []))


def get_movie_keywords(movie_id: int):
    if not movie_id or not TMDB_API_KEY:
        return []

    try:
        # movie_id qui è il movielens id del DB locale.
        # Cerchiamo prima il titolo corrispondente nel DB locale.
        conn = get_connection()
        cursor = conn.cursor()

        cursor.execute("""
        SELECT title
        FROM titles
        WHERE movielens_movie_id = ?
        LIMIT 1
        """, (movie_id,))

        row = cursor.fetchone()
        conn.close()

        if not row:
            return []

        movie_title = row[0]
        tmdb_match = get_movie_tmdb_match(movie_title)

        if not tmdb_match or not tmdb_match.get("tmdb_id"):
            return []

        url = f"https://api.themoviedb.org/3/movie/{tmdb_match['tmdb_id']}/keywords"
        params = {
            "api_key": TMDB_API_KEY
        }

        response = requests.get(url, params=params, timeout=5)
        data = response.json()

        results = []
        for item in data.get("keywords", []):
            name = item.get("name")
            if name:
                results.append(name.strip().lower())

        return results

    except Exception:
        return []

# Cache titoli localizzati — evita chiamate TMDb ripetute per lo stesso titolo
_localized_title_cache: dict = {}

def get_tmdb_localized_title(title: str):
    if title in _localized_title_cache:
        return _localized_title_cache[title]
    if not TMDB_API_KEY:
        return None

    try:
        url = "https://api.themoviedb.org/3/search/movie"
        params = {
            "api_key": TMDB_API_KEY,
            "query": title,
            "language": "it-IT"
        }

        response = requests.get(url, params=params, timeout=5)
        data = response.json()

        if data.get("results"):
            first = data["results"][0]
            localized_title = first.get("title")
            original_title  = first.get("original_title")

            # Usa solo il titolo localizzato — niente AKA che allunga inutilmente
            result = localized_title or original_title

            _localized_title_cache[title] = result
            return result

    except Exception:
        pass

    _localized_title_cache[title] = None
    return None

def search_tmdb_movies(query: str, limit: int = 10):
    if not TMDB_API_KEY:
        return []

    try:
        url = "https://api.themoviedb.org/3/search/movie"
        params = {
            "api_key": TMDB_API_KEY,
            "query": query,
            "language": "it-IT"
        }

        response = requests.get(url, params=params, timeout=5)
        data = response.json()

        results = []
        for item in data.get("results", [])[:limit]:
            results.append({
                "title_it": item.get("title"),
                "original_title": item.get("original_title"),
            })

        return results

    except Exception:
        return []

def get_movie_poster(title: str):
    if not TMDB_API_KEY:
        return None

    try:
        url = "https://api.themoviedb.org/3/search/movie"
        params = {
            "api_key": TMDB_API_KEY,
            "query": title
        }

        response = requests.get(url, params=params, timeout=15)
        data = response.json()

        if data.get("results"):
            poster_path = data["results"][0].get("poster_path")
            if poster_path:
                return f"https://image.tmdb.org/t/p/w200{poster_path}"

    except Exception:
        return None

    return None

def get_movie_tmdb_info(title: str):
    """Recupera info film TMDb (poster, titolo, overview). Cached 24h memoria + 7gg DB."""
    if not TMDB_API_KEY:
        return {
            "poster_url": None,
            "display_title": title,
            "overview": None,
        }
    if not title or not title.strip():
        return {"poster_url": None, "display_title": title, "overview": None, "tmdb_id": None}

    cache_key = f"movie:tmdb_info:{title.strip().lower()}"
    cached = cached_call(cache_key, lambda: _get_movie_tmdb_info_uncached(title))
    return cached if cached else {"poster_url": None, "display_title": title, "overview": None, "tmdb_id": None}


def _get_movie_tmdb_info_uncached(title: str):
    try:
        url = "https://api.themoviedb.org/3/search/movie"
        params = {
            "api_key": TMDB_API_KEY,
            "query": title,
            "language": "it-IT"
        }

        response = requests.get(url, params=params, timeout=5)
        data = response.json()

        if data.get("results"):
            first = data["results"][0]

            poster_path = first.get("poster_path")
            poster_url = f"https://image.tmdb.org/t/p/w300{poster_path}" if poster_path else None

            localized_title = first.get("title")
            original_title = first.get("original_title")
            overview = first.get("overview")

            if localized_title and original_title and localized_title != original_title:
                display_title = f"{localized_title} ({original_title})"
            else:
                display_title = localized_title or original_title or title

            return {
                "poster_url": poster_url,
                "display_title": display_title,
                "overview": overview,
                "tmdb_id": first.get("id"),
            }

    except Exception:
        pass

    return {
        "poster_url": None,
        "display_title": title,
        "overview": None,
        "tmdb_id": None,
    }


def get_top_rated_recent(limit: int = 10) -> list:
    """
    I più apprezzati del momento: film e serie TV usciti negli ultimi 6 mesi
    con almeno 500 voti e rating >= 7.0. Pool di 40 titoli shufflati con seed
    giornaliero (cambia ogni giorno, stabile durante la giornata).
    """
    if not TMDB_API_KEY:
        return []

    import datetime, random

    # Data 6 mesi fa
    today = datetime.date.today()
    six_months_ago = (today - datetime.timedelta(days=180)).isoformat()

    base_params = {
        "api_key":           TMDB_API_KEY,
        "language":          "it-IT",
        "sort_by":           "vote_count.desc",
        "vote_count.gte":    500,
        "vote_average.gte":  7.0,
        "with_original_language": "en|it|fr|es|de|ko|ja",
    }

    pool = []

    # Film
    try:
        r = requests.get(
            "https://api.themoviedb.org/3/discover/movie",
            params={**base_params,
                    "primary_release_date.gte": six_months_ago,
                    "region": "IT",
                    "include_adult":  "false",
                },
            timeout=6
        )
        for item in r.json().get("results", [])[:25]:
            # Filtro contenuti per adulti (difensivo)
            if _is_adult_content(item):
                continue
            pp = item.get("poster_path")
            # Strategia D: titolo leggibile (latino), altrimenti scarta
            title = pick_readable_title(item, "movie")
            if not pp or not title:
                continue
            pool.append({
                "tmdb_id":      item.get("id"),
                "title":        title,
                "content_type": "movie",
                "poster_url":   f"https://image.tmdb.org/t/p/w342{pp}",
                "overview":     (item.get("overview") or "")[:160],
                "vote_average": round(item.get("vote_average", 0), 1),
                "vote_count":   item.get("vote_count", 0),
                "release_date": item.get("release_date", ""),
                "label":        "Film",
            })
    except Exception:
        pass

    # Serie TV
    try:
        r = requests.get(
            "https://api.themoviedb.org/3/discover/tv",
            params={**base_params,
                    "first_air_date.gte": six_months_ago,
                    "watch_region": "IT",
                    "include_adult":  "false",
                },
            timeout=6
        )
        for item in r.json().get("results", [])[:25]:
            # Filtro contenuti per adulti (difensivo)
            if _is_adult_content(item):
                continue
            pp = item.get("poster_path")
            # Strategia D: titolo leggibile (latino), altrimenti scarta
            title = pick_readable_title(item, "tv")
            if not pp or not title:
                continue
            pool.append({
                "tmdb_id":      item.get("id"),
                "title":        title,
                "content_type": "tv",
                "poster_url":   f"https://image.tmdb.org/t/p/w342{pp}",
                "overview":     (item.get("overview") or "")[:160],
                "vote_average": round(item.get("vote_average", 0), 1),
                "vote_count":   item.get("vote_count", 0),
                "release_date": item.get("first_air_date", ""),
                "label":        "Serie TV",
            })
    except Exception:
        pass

    if not pool:
        return []

    # Shuffle con seed giornaliero — ogni giorno ordine diverso, stabile durante la giornata
    seed = int(today.strftime("%Y%m%d"))
    rng = random.Random(seed)
    rng.shuffle(pool)

    return pool[:limit]


def get_trending_tmdb(limit: int = 12):
    """
    Recupera i contenuti trending del giorno da TMDb (film + serie TV).
    Restituisce una lista di dict con: title, content_type, poster_url, label.
    """
    if not TMDB_API_KEY:
        return []

    try:
        url = "https://api.themoviedb.org/3/trending/all/day"
        params = {
            "api_key": TMDB_API_KEY,
            "language": "it-IT",
        }

        response = requests.get(url, params=params, timeout=5)
        data = response.json()

        results = []
        for item in data.get("results", [])[:limit]:
            media_type = item.get("media_type", "")
            if media_type not in ("movie", "tv"):
                continue

            poster_path = item.get("poster_path")
            poster_url = f"https://image.tmdb.org/t/p/w342{poster_path}" if poster_path else None

            if not poster_url:
                continue

            if media_type == "movie":
                # Strategia D: titolo leggibile (latino)
                title = pick_readable_title(item, "movie")
                label = "Film"
            else:
                title = pick_readable_title(item, "tv")
                label = "Serie TV"

            if not title:
                continue

            results.append({
                # tmdb_id: TMDb lo fornisce e finora veniva scartato. Serve al
                # widget iOS per aprire la scheda del titolo mostrato; chi
                # usava gia' questa funzione ignora semplicemente il campo in
                # piu', quindi l'aggiunta non rompe niente.
                "tmdb_id": item.get("id"),
                "title": title,
                "content_type": media_type,
                "poster_url": poster_url,
                "label": label,
                # Il voto serve alla striscia in cima all'app iOS, dove le
                # stelline sono un criterio di scelta a colpo d'occhio. Chi
                # usava gia' questa funzione ignora il campo in piu'.
                "vote_average": round(item.get("vote_average") or 0, 1),
                "overview": (item.get("overview") or "")[:120],
            })

        return results

    except Exception:
        return []


def get_now_playing(limit: int = 8) -> list:
    """
    Film attualmente in sala in Italia (aggiornato giornalmente da TMDb).
    """
    if not TMDB_API_KEY:
        return []

    try:
        resp = requests.get(
            "https://api.themoviedb.org/3/movie/now_playing",
            params={"api_key": TMDB_API_KEY, "language": "it-IT", "region": "IT",
                "include_adult":  "false",
            },
            timeout=5
        )
        results = []
        for item in resp.json().get("results", [])[:limit]:
            poster_path = item.get("poster_path")
            if not poster_path:
                continue
            # Strategia D: titolo leggibile (latino)
            title = pick_readable_title(item, "movie")
            if not title:
                continue
            results.append({
                "tmdb_id": item.get("id"),
                "title": title,
                "poster_url": f"https://image.tmdb.org/t/p/w342{poster_path}",
                "overview": (item.get("overview") or "")[:120],
                "vote_average": round(item.get("vote_average", 0), 1),
                "release_date": item.get("release_date", ""),
                "content_type": "movie",
                "label": "In sala",
            })
        return results
    except Exception:
        return []


def get_upcoming(limit: int = 8) -> list:
    """
    Film in uscita prossimamente in Italia (aggiornato giornalmente da TMDb).
    """
    if not TMDB_API_KEY:
        return []

    try:
        resp = requests.get(
            "https://api.themoviedb.org/3/movie/upcoming",
            params={"api_key": TMDB_API_KEY, "language": "it-IT", "region": "IT",
                "include_adult":  "false",
            },
            timeout=5
        )
        results = []
        for item in resp.json().get("results", [])[:limit]:
            poster_path = item.get("poster_path")
            if not poster_path:
                continue
            # Strategia D: titolo leggibile (latino)
            title = pick_readable_title(item, "movie")
            if not title:
                continue
            results.append({
                "tmdb_id": item.get("id"),
                "title": title,
                "poster_url": f"https://image.tmdb.org/t/p/w342{poster_path}",
                "overview": (item.get("overview") or "")[:120],
                "vote_average": round(item.get("vote_average", 0), 1),
                "release_date": item.get("release_date", ""),
                "content_type": "movie",
                "label": "Prossimamente",
            })
        return results
    except Exception:
        return []


def get_detail_movie(tmdb_id: int) -> dict:
    """
    Detail completo di un film.

    Cache strategy:
    - La risposta TMDb grezza è cached 24h memoria + 7gg DB
    - I providers (mapping nostro + affiliate links) vengono ricalcolati AD OGNI call
      così se cambia AFFILIATE_AMAZON / AFFILIATE_APPLE / PROVIDER_META,
      gli effetti sono immediati senza aspettare la scadenza cache.
    """
    if not TMDB_API_KEY or not tmdb_id:
        return {}

    # Cache key v2 — naming nuovo invalida implicitamente la cache vecchia
    cache_key = f"movie:detail:raw:v2:{tmdb_id}"
    raw = cached_call(cache_key, lambda: _fetch_detail_movie_raw(tmdb_id))
    if not raw:
        return {}

    return _build_movie_detail(tmdb_id, raw)


def _fetch_detail_movie_raw(tmdb_id: int) -> Optional[dict]:
    """Solo fetch grezza da TMDb. NIENTE elaborazione providers/affiliate qui."""
    try:
        r = requests.get(
            f"https://api.themoviedb.org/3/movie/{tmdb_id}",
            params={"api_key": TMDB_API_KEY, "language": "it-IT",
                    "append_to_response": "credits,videos,watch/providers"},
            timeout=8
        )
        d = r.json()
        if d.get("status_code") == 34:  # Not found
            return None
        return d
    except Exception:
        return None


def _build_movie_detail(tmdb_id: int, d: dict) -> dict:
    """
    Costruisce il dict detail completo dai dati grezzi TMDb.
    Mapping providers + affiliate links avvengono qui — NON cachato,
    sempre fresco rispetto alle env vars.
    """
    try:
        # Poster / backdrop
        poster_path   = d.get("poster_path") or ""
        backdrop_path = d.get("backdrop_path") or ""

        # Generi
        genres = [g["name"] for g in d.get("genres", [])]

        # Cast top 8
        cast = []
        for p in d.get("credits", {}).get("cast", [])[:8]:
            cast.append({
                "person_id":   p.get("id"),
                "name":        p.get("name", ""),
                "character":   p.get("character", ""),
                "profile_url": (f"https://image.tmdb.org/t/p/w185{p['profile_path']}"
                                if p.get("profile_path") else ""),
            })

        # Regia
        directors = [p["name"] for p in d.get("credits", {}).get("crew", [])
                     if p.get("job") == "Director"]

        # Trailer YouTube
        trailer_key = ""
        videos = d.get("videos", {}).get("results", [])
        for v in videos:
            if v.get("type") == "Trailer" and v.get("site") == "YouTube":
                trailer_key = v["key"]
                break

        # Watch providers IT
        prov_it = d.get("watch/providers", {}).get("results", {}).get("IT", {})
        jw_link = prov_it.get("link", "")
        title   = d.get("title") or d.get("original_title", "")

        def _parse_prov(items):
            out, seen = [], set()
            for p in (items or []):
                pid        = p.get("provider_id")
                logo       = p.get("logo_path", "")
                raw_name   = p.get("provider_name", "")
                prov_name, prov_color = _normalize_provider_name(raw_name, pid)
                # Dedup sul nome FINALE (post-mapping)
                if prov_name in seen:
                    continue
                seen.add(prov_name)
                # Usa link affiliato se disponibile, altrimenti JustWatch
                aff_link   = _build_affiliate_link(prov_name, title=title, tmdb_id=tmdb_id)
                out.append({
                    "name":       prov_name,
                    "logo_url":   f"https://image.tmdb.org/t/p/w45{logo}" if logo else "",
                    "color":      prov_color,
                    # Ordine: affiliato → link diretto alla piattaforma →
                    # JustWatch. Quest'ultimo resta solo per le piattaforme
                    # che non abbiamo in tabella.
                    "link":       aff_link or _link_diretto_piattaforma(prov_name, title) or jw_link,
                    "is_affiliate": bool(aff_link),
                })
            return out

        return {
            "tmdb_id":      tmdb_id,
            "title":        title,
            "original_title": d.get("original_title", ""),
            "tagline":      d.get("tagline", ""),
            "overview":     d.get("overview", ""),
            "release_date": d.get("release_date", ""),
            "runtime":      d.get("runtime") or 0,
            "vote_average": round(d.get("vote_average", 0), 1),
            "vote_count":   d.get("vote_count", 0),
            "poster_url":   f"https://image.tmdb.org/t/p/w500{poster_path}" if poster_path else "",
            "backdrop_url": f"https://image.tmdb.org/t/p/w1280{backdrop_path}" if backdrop_path else "",
            "genres":       genres,
            "cast":         cast,
            "directors":    directors,
            "trailer_key":  trailer_key,
            "providers": {
                "flatrate": _parse_prov(prov_it.get("flatrate", [])),
                "rent":     _parse_prov(prov_it.get("rent", [])),
                "buy":      _parse_prov(prov_it.get("buy", [])),
                "link":     jw_link,
            },
            "content_type": "movie",
        }
    except Exception:
        return {}


def get_detail_tv(tmdb_id: int) -> dict:
    """
    Detail completo di una serie TV.

    Cache strategy:
    - La risposta TMDb grezza è cached 24h memoria + 7gg DB (non cambia spesso)
    - I providers (mapping nostro + affiliate links) vengono ricalcolati AD OGNI call
      così se cambia AFFILIATE_AMAZON / AFFILIATE_APPLE / PROVIDER_META,
      gli effetti sono immediati senza aspettare la scadenza cache.
    """
    if not TMDB_API_KEY or not tmdb_id:
        return {}

    # Cache key v2 (raw response). Naming nuovo invalida implicitamente la cache vecchia.
    cache_key = f"tv:detail:raw:v2:{tmdb_id}"
    raw = cached_call(cache_key, lambda: _fetch_detail_tv_raw(tmdb_id))
    if not raw:
        return {}

    return _build_tv_detail(tmdb_id, raw)


def _fetch_detail_tv_raw(tmdb_id: int) -> Optional[dict]:
    """Solo fetch grezza da TMDb. NIENTE elaborazione providers/affiliate qui."""
    try:
        r = requests.get(
            f"https://api.themoviedb.org/3/tv/{tmdb_id}",
            params={"api_key": TMDB_API_KEY, "language": "it-IT",
                    "append_to_response": "credits,videos,watch/providers"},
            timeout=8
        )
        d = r.json()
        if d.get("status_code") == 34:  # Not found
            return None
        return d
    except Exception:
        return None


def _build_tv_detail(tmdb_id: int, d: dict) -> dict:
    """
    Costruisce il dict detail completo dai dati grezzi TMDb.
    Questo è il punto dove avviene il mapping providers + affiliate links,
    quindi NON cachato — sempre fresco rispetto alle env vars.
    """
    try:
        poster_path   = d.get("poster_path") or ""
        backdrop_path = d.get("backdrop_path") or ""
        genres        = [g["name"] for g in d.get("genres", [])]

        cast = []
        for p in d.get("credits", {}).get("cast", [])[:8]:
            cast.append({
                "person_id":   p.get("id"),
                "name":        p.get("name", ""),
                "character":   p.get("character", ""),
                "profile_url": (f"https://image.tmdb.org/t/p/w185{p['profile_path']}"
                                if p.get("profile_path") else ""),
            })

        creators = [p["name"] for p in d.get("created_by", [])]

        trailer_key = ""
        for v in d.get("videos", {}).get("results", []):
            if v.get("type") == "Trailer" and v.get("site") == "YouTube":
                trailer_key = v["key"]
                break

        prov_it = d.get("watch/providers", {}).get("results", {}).get("IT", {})
        jw_link = prov_it.get("link", "")
        title   = d.get("name") or d.get("original_name", "")

        def _parse_prov(items):
            out, seen = [], set()
            for p in (items or []):
                pid        = p.get("provider_id")
                logo       = p.get("logo_path", "")
                raw_name   = p.get("provider_name", "")
                prov_name, prov_color = _normalize_provider_name(raw_name, pid)
                # Dedup sul nome FINALE (post-mapping)
                if prov_name in seen:
                    continue
                seen.add(prov_name)
                # Usa link affiliato se disponibile, altrimenti JustWatch
                aff_link   = _build_affiliate_link(prov_name, title=title, tmdb_id=tmdb_id)
                out.append({
                    "name":       prov_name,
                    "logo_url":   f"https://image.tmdb.org/t/p/w45{logo}" if logo else "",
                    "color":      prov_color,
                    # Ordine: affiliato → link diretto alla piattaforma →
                    # JustWatch. Quest'ultimo resta solo per le piattaforme
                    # che non abbiamo in tabella.
                    "link":       aff_link or _link_diretto_piattaforma(prov_name, title) or jw_link,
                    "is_affiliate": bool(aff_link),
                })
            return out

        seasons = d.get("number_of_seasons") or 0
        episodes = d.get("number_of_episodes") or 0

        return {
            "tmdb_id":        tmdb_id,
            "title":          title,
            "original_title": d.get("original_name", ""),
            "tagline":        d.get("tagline", ""),
            "overview":       d.get("overview", ""),
            "release_date":   d.get("first_air_date", ""),
            "seasons":        seasons,
            "episodes":       episodes,
            # Status TMDb: "Returning Series" (in corso, possibili nuove stagioni),
            # "Ended" (chiusa), "Canceled" (cancellata), "In Production", ecc.
            # last_air_date = data ultimo episodio andato in onda. Usati da
            # series_seasons_cache per detection nuove stagioni nelle serie tracciate.
            "status":         d.get("status", ""),
            "last_air_date":  d.get("last_air_date", ""),
            "vote_average":   round(d.get("vote_average", 0), 1),
            "vote_count":     d.get("vote_count", 0),
            "poster_url":     f"https://image.tmdb.org/t/p/w500{poster_path}" if poster_path else "",
            "backdrop_url":   f"https://image.tmdb.org/t/p/w1280{backdrop_path}" if backdrop_path else "",
            "genres":         genres,
            "cast":           cast,
            "creators":       creators,
            "trailer_key":    trailer_key,
            "providers": {
                "flatrate": _parse_prov(prov_it.get("flatrate", [])),
                "rent":     _parse_prov(prov_it.get("rent", [])),
                "buy":      _parse_prov(prov_it.get("buy", [])),
                "link":     jw_link,
            },
            "content_type": "tv",
        }
    except Exception:
        return {}


def get_tv_season_episodes(tmdb_id: int, season_number: int) -> list:
    """
    Fetcha la lista episodi di una stagione di una serie da TMDb.
    Endpoint: /tv/{tmdb_id}/season/{season_number}?language=it-IT
    Restituisce lista di dict, ognuno con i campi necessari per renderizzare
    la sezione "Episodi" del detail page. Niente cache (la cache è gestita da
    db.get_series_episodes_cache / db.upsert_series_episodes_cache nel chiamante).

    Campi per episodio:
      - ep:        numero episodio (intero)
      - title:     titolo italiano TMDb (o originale come fallback)
      - overview:  trama breve (può essere stringa vuota se non disponibile)
      - air_date:  data uscita 'YYYY-MM-DD' (può essere stringa vuota)
      - runtime:   durata minuti (int, 0 se ignota)
      - still_url: URL still TMDb (poster episodio) o stringa vuota
      - is_future: True se air_date > oggi (per badge "in uscita")
      - vote_avg:  rating TMDb (0-10), 0 se nessun voto
    """
    if not TMDB_API_KEY:
        return []

    try:
        import datetime
        today_iso = datetime.date.today().isoformat()
        url = f"https://api.themoviedb.org/3/tv/{int(tmdb_id)}/season/{int(season_number)}"
        r = requests.get(url, params={
            "api_key":  TMDB_API_KEY,
            "language": "it-IT",
        }, timeout=6)
        if r.status_code != 200:
            return []
        d = r.json() or {}
        eps_raw = d.get("episodes") or []

        out = []
        for ep in eps_raw:
            air = (ep.get("air_date") or "").strip()
            is_future = bool(air and air > today_iso)
            still = ep.get("still_path") or ""
            out.append({
                "ep":        ep.get("episode_number") or 0,
                "title":     (ep.get("name") or "").strip(),
                "overview":  (ep.get("overview") or "").strip(),
                "air_date":  air,
                "runtime":   ep.get("runtime") or 0,
                "still_url": f"https://image.tmdb.org/t/p/w300{still}" if still else "",
                "is_future": is_future,
                "vote_avg":  round(ep.get("vote_average") or 0, 1),
            })
        # Ordina per numero episodio (di solito già ordinato ma per sicurezza)
        out.sort(key=lambda e: e["ep"])
        return out
    except Exception:
        return []


def get_cinema_news(limit: int = 8) -> list:
    """
    Contenuti editoriali dalla sezione 'Dal mondo del cinema':
    mix di film recenti su TMDb presentati con backdrop/poster.
    Sempre funzionante, sempre con immagini.
    """
    if not TMDB_API_KEY:
        return []

    items = []

    # 1. Film usciti di recente (ultimi 60 giorni) — con backdrop
    try:
        import datetime
        sixty_days_ago = (datetime.date.today() - datetime.timedelta(days=60)).isoformat()
        r = requests.get(
            "https://api.themoviedb.org/3/discover/movie",
            params={
                "api_key": TMDB_API_KEY,
                "language": "it-IT",
                "region": "IT",
                "sort_by": "popularity.desc",
                "primary_release_date.gte": sixty_days_ago,
                "vote_count.gte": 50,
                "include_adult":  "false",
            },
            timeout=6
        )
        movie_added = 0
        for item in r.json().get("results", []):
            if movie_added >= 4:
                break
            # Filtro contenuti per adulti (difensivo)
            if _is_adult_content(item):
                continue
            # Strategia E: stesso setaccio delle serie (trama it-IT, voti, immagini)
            if is_low_value_feed_item(item, "movie"):
                continue
            bp = item.get("backdrop_path") or item.get("poster_path")
            if not bp: continue
            # Strategia D: titolo leggibile (latino)
            title = pick_readable_title(item, "movie")
            if not title: continue
            tmdb_id = item.get("id")
            items.append({
                "title":     title,
                "link":      f"/film/{tmdb_id}" if tmdb_id else "/",
                "summary":   (item.get("overview") or "")[:160],
                "source":    "Al cinema",
                "thumb":     f"https://image.tmdb.org/t/p/w780{bp}",
                "tmdb_id":   tmdb_id,
                "internal":  True,
            })
            movie_added += 1
    except Exception:
        pass

    # 2. Serie TV popolari recenti
    #    Strategia E: si usa /discover/tv al posto di /tv/popular perche'
    #    permette di escludere generi e imporre una soglia voti LATO SERVER
    #    (tv/popular non accetta filtri). Si prende una pagina intera e si
    #    filtra a valle, fermandosi alle prime 4 card valide.
    try:
        r = requests.get(
            "https://api.themoviedb.org/3/discover/tv",
            params={
                "api_key": TMDB_API_KEY,
                "language": "it-IT",
                "sort_by": "popularity.desc",
                "without_genres": ",".join(str(g) for g in sorted(_FEED_EXCLUDED_TV_GENRES)),
                "vote_count.gte": _FEED_MIN_VOTES_TV,
                "include_adult":  "false",
            },
            timeout=6
        )
        tv_added = 0
        for item in r.json().get("results", []):
            if tv_added >= 4:
                break
            # Filtro contenuti per adulti (difensivo)
            if _is_adult_content(item):
                continue
            # Strategia E: scarta TG, telenovelas, titoli senza trama it-IT,
            # sconosciuti e senza immagini (rete di sicurezza lato client)
            if is_low_value_feed_item(item, "tv"):
                continue
            bp = item.get("backdrop_path") or item.get("poster_path")
            if not bp: continue
            # Strategia D: titolo leggibile (latino)
            title = pick_readable_title(item, "tv")
            if not title: continue
            tmdb_id = item.get("id")
            items.append({
                "title":     title,
                "link":      f"/serie/{tmdb_id}" if tmdb_id else "/",
                "summary":   (item.get("overview") or "")[:160],
                "source":    "Serie del momento",
                "thumb":     f"https://image.tmdb.org/t/p/w780{bp}",
                "tmdb_id":   tmdb_id,
                "internal":  True,
            })
            tv_added += 1
    except Exception:
        pass

    # Mescola film e serie
    import random
    random.shuffle(items)
    return items[:limit]



def righe_catalogo_seo(query: str, content_type: str = "movie", limit: int = 10) -> list:
    """
    Righe GREZZE del catalogo `seo_titles` che iniziano con la query.

    ⚠️ Restituisce i campi come stanno in tabella — tmdb_id, title, year,
    popularity, poster_path — senza dargli una forma. Le due ricerche che la
    usano (film e serie) hanno formati di risultato diversi, e ognuna adatta
    per conto suo: la query SQL invece resta una sola, cosi' se un giorno
    cambia il criterio di match cambia per entrambe.

    Perche' esiste, vedi `_cerca_nel_catalogo_seo` qui sotto.
    """
    q = (query or "").strip().lower()
    if len(q) < 2:
        return []

    # ⚠️ Gli speciali di LIKE vanno neutralizzati, altrimenti una query che
    # contiene % o _ diventa un carattere jolly e restituisce mezzo catalogo.
    q_esc = q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")

    try:
        import sqlite3 as _sqlite3
        from core.seo_pages import SEO_DB_PATH  # import locale: evita il ciclo
    except Exception:
        return []

    try:
        conn = _sqlite3.connect(SEO_DB_PATH, timeout=2)
        conn.row_factory = _sqlite3.Row
        cur = conn.cursor()
        # Due forme: il titolo INIZIA con la query, oppure una sua parola
        # inizia con la query ("padri" deve trovare "Il padrino").
        cur.execute("""
            SELECT tmdb_id, title, year, popularity, poster_path
            FROM seo_titles
            WHERE content_type = ?
              AND (LOWER(title) LIKE ? ESCAPE '\\'
                   OR LOWER(title) LIKE ? ESCAPE '\\')
            ORDER BY popularity DESC
            LIMIT ?
        """, (content_type, f"{q_esc}%", f"% {q_esc}%", limit))
        righe = [dict(r) for r in cur.fetchall()]
        conn.close()
        return [r for r in righe if (r.get("title") or "").strip()]
    except Exception:
        return []


def _cerca_nel_catalogo_seo(query: str, content_type: str = "movie", limit: int = 10) -> list:
    """
    Cerca per PREFISSO nel catalogo `seo_titles`.

    ⚠️ Perche' esiste questa funzione.
    La ricerca di TMDb (/search/movie) e' una ricerca PER PAROLE, non per
    prefissi: privilegia pesantemente chi ha la parola intera. Digitando
    "inter" restituisce "Inter. Due Stelle sul Cuore" (0 voti),
    "inter.m@tes" (1 voto), "Inter Rail"... e "Interstellar", con 41.581 voti,
    finisce alla posizione 45 su 4128 risultati. Per "titan" il vero "Titanic"
    non compare nemmeno nelle prime 120.

    Allargare il bacino non risolve: la profondita' necessaria e'
    imprevedibile, e sei chiamate HTTP a ogni lettera digitata sono fuori
    discussione per un autocomplete.

    `seo_titles` invece e' una tabella locale con i ~700 titoli piu' popolari
    e piu' votati di TMDb, gia' costruita per le pagine /dove-vedere e
    aggiornata ogni settimana. Un LIKE con indice ci mette un millisecondo e
    contiene esattamente i titoli che la gente cerca.
    """
    out = []
    for r in righe_catalogo_seo(query, content_type=content_type, limit=limit):
        titolo = (r.get("title") or "").strip()
        out.append({
            "movie_id":      None,
            "tmdb_id":       r.get("tmdb_id"),
            "title":         titolo,
            "display_title": titolo,
            "poster_url":    (f"https://image.tmdb.org/t/p/w185{r.get('poster_path')}"
                              if r.get("poster_path") else ""),
            "year":          str(r.get("year") or ""),
            "_popularity":   float(r.get("popularity") or 0),
            "_vote_count":   0,
            # Marcatore per il punteggio: vedi score() in search_movies_fast.
            "_dal_catalogo": True,
        })
    return out


def search_movies_fast(query: str, limit: int = 8) -> list:
    """
    Ricerca veloce film con ranking per popolarità (titoli famosi prima).

    Strategia ibrida:
    - Query corte (≤3 char): TMDb-first → risultati ordinati per popolarità.
      DB locale solo come complemento per indicizzare titoli storici/MovieLens
      che TMDb non rankerebbe in alto.
    - Query lunghe (4+ char): TMDb + DB locale paralleli, scoring custom che
      combina match esatto, startsWith, popolarità.

    Cache:
    - L1 in-memory (dict modulo) → istantanea per query ripetute nella stessa request
    - L2 tmdb_cache (DB) → 24h, condivisa fra processi/restart
    """
    query = query.strip()
    if len(query) < 2:
        return []

    import re as _re
    def normalize(s):
        return _re.sub(r"[-\'\s]+", " ", s).strip().lower()

    q_lower = query.lower()
    q_norm = normalize(query)

    # Cache key (stabile, case-insensitive)
    # ⚠️ v3 e non v2: la chiave va cambiata OGNI VOLTA che cambia la forma dei
    # risultati. Quando sono stati aggiunti poster_url e year, la chiave e'
    # rimasta v2: le voci salvate prima continuavano a essere servite senza i
    # campi nuovi, e la ricerca mostrava titoli senza locandina ne' anno pur
    # avendo il codice corretto in produzione.
    # ⚠️ v5: cambiato il criterio di ordinamento (vedi score() piu' sotto). La
    # chiave DEVE cambiare a ogni modifica della forma O DELL'ORDINE dei
    # risultati, altrimenti per 24 ore si continua a servire la graduatoria
    # vecchia e la correzione sembra non aver funzionato.
    cache_key = f"search_movie_v6:{q_lower}:{limit}"

    # L2 cache hit?
    try:
        from core.tmdb_cache import cache_get, cache_set
        cached = cache_get(cache_key)
        if cached is not None:
            return cached
    except Exception:
        cache_get = None
        cache_set = None

    # ── 1. TMDb search ─────────────────────────────────────────────────
    # Default sort di TMDb è già un mix rilevanza+popolarità.
    # Chiediamo i primi 20 risultati per avere materia per il ranking custom.
    tmdb_results = []
    if TMDB_API_KEY:
        try:
            r = requests.get(
                "https://api.themoviedb.org/3/search/movie",
                params={
                    "api_key": TMDB_API_KEY,
                    "query": query,
                    "language": "it-IT",
                    "include_adult": "false",
                },
                timeout=4
            )
            for item in r.json().get("results", [])[:20]:
                # Filtro contenuti per adulti (difensivo)
                if _is_adult_content(item):
                    continue
                t_it   = (item.get("title") or "").strip()
                t_orig = (item.get("original_title") or "").strip()
                if not t_it and not t_orig:
                    continue

                display = t_it or t_orig
                base    = t_orig or t_it

                pop = float(item.get("popularity") or 0)
                vc  = int(item.get("vote_count") or 0)

                # Filtro qualità minima: scarta titoli con ZERO voti
                # (sono spesso schede placeholder / film sconosciuti)
                if vc < 1:
                    continue

                tmdb_results.append({
                    "movie_id":      item.get("id"),
                    "tmdb_id":       item.get("id"),
                    "title":         base,
                    "display_title": display,
                    # ⚠️ poster_path e release_date arrivano gia' nella stessa
                    # risposta TMDb: non metterli significava una lista di
                    # risultati senza locandine ne' anno — e con titoli come
                    # "Titanic", che esistono in piu' versioni, senza anno non
                    # si capisce quale si sta aprendo. Nessuna chiamata in piu'.
                    "poster_url":    (f"https://image.tmdb.org/t/p/w185{item.get('poster_path')}"
                                      if item.get("poster_path") else ""),
                    "year":          (item.get("release_date")
                                      or item.get("first_air_date") or "")[:4],
                    "_popularity":   pop,
                    "_vote_count":   vc,
                })
        except Exception:
            pass

    # ── 2. DB locale (fallback / complemento) ─────────────────────────
    db_results = []
    if len(tmdb_results) < limit:  # solo se TMDb non ne ha trovati abbastanza
        try:
            conn = get_connection()
            cursor = conn.cursor()
            cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='titles'")
            if cursor.fetchone():
                cursor.execute("""
                    SELECT movielens_movie_id, title
                    FROM titles
                    WHERE LOWER(title) LIKE LOWER(?)
                    ORDER BY LENGTH(title) ASC
                    LIMIT ?
                """, (f"%{query}%", limit * 2))
                rows = cursor.fetchall()
                conn.close()

                # Evita di duplicare titoli già in tmdb_results
                tmdb_titles_lower = {r["title"].lower() for r in tmdb_results}
                tmdb_titles_lower |= {r["display_title"].lower() for r in tmdb_results}
                for row in rows:
                    title = row[1]
                    if title.lower() in tmdb_titles_lower:
                        continue
                    display = _localized_title_cache.get(title, title)
                    db_results.append({
                        "movie_id":      row[0],
                        "tmdb_id":       None,  # DB locale non ha tmdb_id
                        "title":         title,
                        "display_title": display or title,
                        "_popularity":   0,
                        "_vote_count":   0,
                    })
            else:
                conn.close()
        except Exception:
            pass

    # ── 3. Ranking custom: combina match qualitá + fama ────────────────
    # Articoli iniziali da ignorare nel match prefisso: senza questo "Il
    # cavaliere oscuro" non scatta lo startsWith su "cav" e viene scavalcato da
    # titoli oscuri. Stessa lista usata in search_tv_series.
    _ARTICLES = ("the ", "a ", "an ", "la ", "le ", "lo ", "il ", "l'",
                 "i ", "gli ", "un ", "una ", "uno ")

    def _strip_article(s: str) -> str:
        for art in _ARTICLES:
            if s.startswith(art):
                return s[len(art):]
        return s

    def score(item):
        title_l = (item.get("title") or "").lower()
        disp_l  = (item.get("display_title") or "").lower()
        title_na = _strip_article(title_l)
        disp_na  = _strip_article(disp_l)

        s = 0
        # ⚠️ Match esatto, pesato sulla LUNGHEZZA della query.
        #
        # Prima valeva 10000 fisso. Ma "esatto" e' una prova forte solo se
        # l'utente ha scritto un titolo per intero: su un prefisso corto che
        # per caso coincide con un titolo brevissimo non vuol dire niente.
        # Digitando "titan" il film "Titan" risultava match esatto e scavalcava
        # "Titanic" — e nessuno scrive "titan" pensando al film del 2018.
        #
        # Sotto le 6 lettere un match esatto vale quanto un prefisso, e a
        # decidere resta la fama. Oltre, il bonus cresce fino a diventare
        # dominante: chi scrive "interstellar" per intero vuole quello.
        if q_lower in (title_l, disp_l, title_na, disp_na):
            s += 5000 + max(0, len(q_lower) - 6) * 700
        # StartsWith: boost grande (es. "inter" → "Interstellar")
        elif (title_l.startswith(q_lower) or disp_l.startswith(q_lower)
              or title_na.startswith(q_lower) or disp_na.startswith(q_lower)):
            s += 5000
        # Word-startsWith: una parola del titolo inizia col query
        elif any(w.startswith(q_lower) for w in title_l.split()) or \
             any(w.startswith(q_lower) for w in disp_l.split()):
            s += 2000
        # Contains: match generico
        elif q_lower in title_l or q_lower in disp_l:
            s += 500

        # ⚠️ Tie-breaker FAMA: vote_count, non popularity.
        #
        # Prima il peso stava sulla popularity (log10 * 100) con un bonus
        # simbolico di 50 sul vote_count. Ma la popularity di TMDb e' una
        # metrica di TENDENZA: misura quanto una scheda viene consultata in
        # questi giorni, non quanto il film e' noto. Un film uscito ieri puo'
        # averla a 200, "Interstellar" a 40 — e fra due titoli che iniziano
        # entrambi per "inter" vinceva quello che nessuno conosce.
        #
        # vote_count sono i voti accumulati in tutta la vita del titolo: non
        # cala, e distingue un classico da una novita' qualunque. Stessa
        # correzione gia' applicata a search_tv_series, che qui non era mai
        # arrivata.
        #
        # Il peso (log10 * 300) e' alto ma resta SOTTO i salti di match-tier:
        # un vote_count enorme vale ~1700, il gap fra un tier e l'altro e'
        # 2500+. Rompe i pari-merito senza mai scavalcare un match migliore.
        import math
        if item.get("_dal_catalogo"):
            # ⚠️ Le righe del catalogo SEO non hanno vote_count, ma hanno un
            # segnale piu' forte: la loro semplice PRESENZA in quella tabella.
            # Ci finiscono solo i titoli che stanno nelle prime 400 posizioni
            # di /movie/popular e /movie/top_rated, ricalcolate ogni settimana.
            # Essere li' dentro vale gia' quanto un vote_count alto; fra loro
            # si ordina per popularity, che in un insieme gia' filtrato per
            # fama torna a essere un criterio sensato.
            s += 1000
            s += math.log10(float(item.get("_popularity") or 0) + 1) * 100
        else:
            vc = int(item.get("_vote_count") or 0)
            s += math.log10(vc + 1) * 300
            pop = float(item.get("_popularity") or 0)
            s += math.log10(pop + 1) * 50

        return s

    # ── 2-bis. Catalogo SEO locale (prefissi) ─────────────────────────
    # ⚠️ SEMPRE, non solo come ripiego. E' una query locale con indice: costa
    # un millisecondo e non tocca la rete. Serve perche' la ricerca di TMDb
    # non trova i prefissi (vedi _cerca_nel_catalogo_seo): senza questa riga,
    # "inter" non restituisce Interstellar e "titan" non restituisce Titanic,
    # per quante pagine si scarichino.
    seo_results = _cerca_nel_catalogo_seo(query, content_type="movie", limit=limit + 4)

    combined = tmdb_results + seo_results + db_results
    # Calcola score una volta sola e tieni traccia (servirà per merge client-side
    # quando la lente unisce risultati film+TV)
    scored = [(item, score(item)) for item in combined]
    scored.sort(key=lambda x: -x[1])

    # Pulisci campi interni prima di restituire
    cleaned = []
    seen = set()
    seen_ids = set()
    for item, s in scored:
        # ⚠️ Dedup per tmdb_id PRIMA che per titolo: lo stesso film puo'
        # arrivare sia da TMDb sia dal catalogo SEO con il titolo scritto in
        # modo leggermente diverso, e il confronto sul testo non lo
        # intercetterebbe.
        tid = item.get("tmdb_id")
        if tid:
            if tid in seen_ids:
                continue
            seen_ids.add(tid)

        # Dedup finale per titolo (case-insensitive)
        key = (item.get("display_title") or item.get("title", "")).lower()
        if key in seen:
            continue
        seen.add(key)
        cleaned.append({
            "movie_id":      item.get("movie_id"),
            "tmdb_id":       item.get("tmdb_id"),
            "title":         item.get("title"),
            "display_title": item.get("display_title"),
            # ⚠️ ERA QUI il buco. poster_url e year venivano popolati piu'
            # sopra dai dati TMDb, ma questo blocco ricostruisce ogni voce da
            # zero con i soli campi elencati: tutto il resto spariva. Aggiungerli
            # a monte non serviva a niente, e la ricerca mostrava titoli senza
            # locandina ne' anno nonostante il codice sembrasse corretto.
            # I risultati del DB locale non li hanno: restano stringhe vuote,
            # che l'app gestisce gia' mostrando il segnaposto.
            "poster_url":    item.get("poster_url") or "",
            "year":          item.get("year") or "",
            "_score":        round(s, 1),  # esposto per merge client-side
        })
        if len(cleaned) >= limit:
            break

    # Cache risultato (24h: popolarità non cambia in fretta)
    if cache_set:
        try:
            cache_set(cache_key, cleaned, ttl=24 * 60 * 60)
        except Exception:
            pass

    return cleaned


def search_tv_fast(query: str, limit: int = 8) -> list:
    """Ricerca veloce serie TV su DB locale."""
    from core.recommendation_tv import search_tv_series
    try:
        results = search_tv_series(query, limit=limit)
        return results
    except Exception:
        return []



def get_person_detail(person_id: int) -> dict:
    """Dati persona (bio, foto, filmografia) — in cache (era 1 chiamata TMDb
    a ogni vista di /persona). Il filtro adult nei credits resta nella rotta."""
    if not TMDB_API_KEY or not person_id:
        return {}
    return cached_call(f"person:detail:v1:{person_id}",
                       lambda: _get_person_detail_uncached(person_id))


def _get_person_detail_uncached(person_id: int) -> dict:
    """
    Dati completi di un attore/regista: bio, foto, filmografia completa.
    Usa append_to_response per una sola chiamata API.
    """
    if not TMDB_API_KEY or not person_id:
        return {}
    try:
        r = requests.get(
            f"https://api.themoviedb.org/3/person/{person_id}",
            params={
                "api_key": TMDB_API_KEY,
                "language": "it-IT",
                "append_to_response": "movie_credits,tv_credits",
            },
            timeout=8
        )
        d = r.json()
        if d.get("status_code") == 34:
            return {}

        profile = d.get("profile_path","")

        # Film — ordina per popolarità, filtra senza poster
        movies = []
        seen = set()
        for m in sorted(d.get("movie_credits",{}).get("cast",[]),
                        key=lambda x: x.get("popularity",0), reverse=True):
            mid = m.get("id")
            if not mid or mid in seen: continue
            seen.add(mid)
            pp = m.get("poster_path","")
            movies.append({
                "tmdb_id":    mid,
                "title":      m.get("title") or m.get("original_title",""),
                "poster_url": f"https://image.tmdb.org/t/p/w342{pp}" if pp else "",
                "year":       (m.get("release_date") or "")[:4],
                "character":  m.get("character",""),
                "vote":       round(m.get("vote_average",0),1),
            })

        # Serie TV
        tvs = []
        seen_tv = set()
        for t in sorted(d.get("tv_credits",{}).get("cast",[]),
                        key=lambda x: x.get("popularity",0), reverse=True):
            tid = t.get("id")
            if not tid or tid in seen_tv: continue
            seen_tv.add(tid)
            pp = t.get("poster_path","")
            tvs.append({
                "tmdb_id":    tid,
                "title":      t.get("name") or t.get("original_name",""),
                "poster_url": f"https://image.tmdb.org/t/p/w342{pp}" if pp else "",
                "year":       (t.get("first_air_date") or "")[:4],
                "character":  t.get("character",""),
                "vote":       round(t.get("vote_average",0),1),
            })

        # Bio troncata a 500 char
        bio = (d.get("biography") or "")
        bio_short = bio[:500] + ("…" if len(bio) > 500 else "")

        return {
            "person_id":   person_id,
            "name":        d.get("name",""),
            "birthday":    d.get("birthday",""),
            "deathday":    d.get("deathday",""),
            "place_of_birth": d.get("place_of_birth",""),
            "biography":   bio,
            "biography_short": bio_short,
            "profile_url": f"https://image.tmdb.org/t/p/w342{profile}" if profile else "",
            "known_for":   d.get("known_for_department",""),
            "movies":      movies,
            "tvs":         tvs,
        }
    except Exception:
        return {}



# Mappa generi TMDb
GENRE_MAP_MOVIE = {
    "azione": 28, "avventura": 12, "animazione": 16, "commedia": 35,
    "crimine": 80, "documentario": 99, "dramma": 18, "fantasy": 14,
    "horror": 27, "musica": 10402, "mistero": 9648, "romantico": 10749,
    "fantascienza": 878, "thriller": 53, "guerra": 10752, "western": 37,
}

GENRE_MAP_TV = {
    "azione": 10759, "animazione": 16, "commedia": 35, "crimine": 80,
    "documentario": 99, "dramma": 18, "fantasy": 10765, "kids": 10762,
    "mistero": 9648, "news": 10763, "reality": 10764, "fantascienza": 10765,
    "soap": 10766, "talk": 10767, "thriller": 9648, "guerra": 10768, "western": 37,
}

# I generi vengono uniti con "|" (OR su TMDb): basta UNO dei generi elencati.
# Per questo qui devono comparire SOLO generi che definiscono davvero il mood.
#
# BUG STORICO: "romantico" era [10749, 35, 18] e il codice prendeva i primi
# due -> "10749|35" = Romance OPPURE Commedia. Siccome Commedia e Dramma sono
# i due generi piu' popolati di TMDb, l'OR li faceva vincere e sotto "Romantico"
# finiva qualunque commedia (Deadpool, Jackass, Toy Story, Bud Spencer).
# Regola da rispettare aggiungendo mood: mai mettere 35 (Commedia) o 18
# (Dramma) accanto a un genere piu' specifico.
#
# "exclude" -> without_genres: taglia i generi che contraddicono il mood.
MOOD_GENRES = {
    "leggero":      {"movie": [35, 16],       "tv": [35, 16, 10762],
                     "exclude": [27, 53, 80, 10752]},          # horror/thriller/crime/guerra
    "intenso":      {"movie": [53, 80],       "tv": [9648, 80],
                     "exclude": [35, 16, 10751]},              # commedia/animazione/family
    "romantico":    {"movie": [10749],        "tv": [10749],
                     "exclude": [27, 53, 99, 10752]},          # horror/thriller/doc/guerra
    "adrenalinico": {"movie": [28, 12],       "tv": [10759],
                     "exclude": [99, 10751, 10402]},           # doc/family/musical
    "riflessivo":   {"movie": [18, 99, 36],   "tv": [18, 99, 10768],
                     "exclude": [28, 27, 35, 12]},             # azione/horror/commedia/avventura
    # TMDb non ha un genere Horror per le serie TV (27 esiste solo per i film):
    # il piu' vicino e' 9648 Mistero. Prima "spaventoso" TV era [9648, 80] =
    # IDENTICO a "intenso" TV -> i due mood restituivano la stessa lista.
    # Ora Crime resta a "intenso" (polizieschi) e "spaventoso" tiene il
    # mistero/soprannaturale escludendolo.
    "spaventoso":   {"movie": [27],           "tv": [9648],
                     "exclude": [35, 16, 10751, 10749],        # commedia/animazione/family/romance
                     "exclude_tv": [35, 16, 10751, 10749, 80]},
}


# ── Taratura della media bayesiana (usata da get_scopri_results) ────────
# TMDb espone una media aritmetica NON pesata. Un titolo votato da 400
# appassionati che l'hanno cercato apposta prende 8,4; uno votato da 40.000
# spettatori qualunque prende 7,6. Non e' qualita': e' l'effetto di una base
# di voto piccola e autoselezionata. Colpisce soprattutto anime e drama
# asiatici, ma anche horror di nicchia e documentari.
#
# Correzione: media bayesiana, la stessa formula della Top 250 di IMDb.
#
#     WR = (v / (v + m)) * R + (m / (v + m)) * C
#
# R = vote_average, v = vote_count, C = media di riferimento del catalogo,
# m = soglia di credibilita'. Meno voti ha un titolo, piu' il suo punteggio
# viene tirato verso C.
#
# I DUE VALORI DA RITOCCARE DOPO I TEST:
#   - risultati troppo pochi su 8+  -> ABBASSARE m
#   - ancora troppo sbilanciato     -> ALZARE m
# Le serie su TMDb hanno basi di voto molto piu' piccole dei film, per questo
# m e' separata per tipo: usare lo stesso valore svuoterebbe le serie.
_BAYES_C       = 6.8
_BAYES_M_MOVIE = 500
_BAYES_M_TV    = 200

# Soglie del filtro voto. La chiave e' la forma canonica che gira nell'URL
# (punto, mai virgola: la virgola resta solo nell'etichetta mostrata).
VOTO_THRESHOLDS = {"7": 7.0, "7.5": 7.5, "8": 8.0}

# Quante pagine TMDb consumare per ogni pagina mostrata quando il filtro voto
# e' attivo (la bayesiana scarta titoli, quindi una pagina sola lascerebbe
# buchi nella griglia). Finestra deterministica: pagina 1 -> TMDb 1-2,
# pagina 2 -> TMDb 3-4... Cosi' non si ripetono titoli tra una pagina e
# l'altra e non serve tenere stato lato server.
_SCOPRI_TMDB_PAGES = 2


def bayesian_rating(vote_average, vote_count, m, c=_BAYES_C):
    """
    Media pesata stile IMDb: penalizza le medie alte costruite su pochi voti.

    Nota importante: con R > C il risultato e' SEMPRE <= R. Quindi il filtro
    bayesiano puo' solo TOGLIERE titoli, mai aggiungerne. Per questo la soglia
    passata a TMDb resta identica a quella chiesta dall'utente e il calcolo si
    applica sopra, come secondo setaccio.
    """
    try:
        v = max(int(vote_count or 0), 0)
        r = float(vote_average or 0.0)
    except (TypeError, ValueError):
        return c
    if v <= 0:
        return c
    return (v / (v + m)) * r + (m / (v + m)) * c


def normalize_voto(voto):
    """
    Forma canonica del parametro voto: accetta virgola o punto, restituisce
    "7" / "7.5" / "8" oppure "" se non riconosciuto.

    Serve perche' il confronto e' per stringa: senza questa, un link condiviso
    con ?voto=7,5 non farebbe scattare nessun filtro, in silenzio e senza
    errore visibile.
    """
    v = (voto or "").strip().replace(",", ".")
    if v.endswith(".0"):
        v = v[:-2]
    return v if v in VOTO_THRESHOLDS else ""

PLATFORM_MAP = {
    # ATTENZIONE: gli ID devono restare allineati a PLATFORM_SLUGS (più in basso).
    # Con watch_region=IT il provider Prime Video su TMDb è 119, NON 9:
    # l'ID 9 è la variante di altri mercati e in Italia non restituisce risultati
    # (causava la schermata vuota su /scopri?piattaforma=prime).
    "netflix":   8,
    "prime":     119,
    "disney":    337,
    "apple":     350,
    "paramount": 531,
    "now":       39,
}


# ── Nazionalita' ────────────────────────────────────────────────────────
# TMDb offre due chiavi diverse e NON intercambiabili:
#   with_original_language  la LINGUA originale (it, fr, ko...)
#   with_origin_country     il PAESE di produzione (US, GB...)
# Per quasi tutte le nazionalita' la lingua basta e identifica meglio
# ("film francesi" = film in francese). Fanno eccezione quelle anglofone:
# "film americani" e "film inglesi" sono entrambi in inglese, e solo il
# paese di produzione li distingue.
PAESE_TMDB = {
    "it": ("lingua", "it"),  "fr": ("lingua", "fr"),  "es": ("lingua", "es"),
    "de": ("lingua", "de"),  "ja": ("lingua", "ja"),  "ko": ("lingua", "ko"),
    "zh": ("lingua", "zh"),  "hi": ("lingua", "hi"),  "ru": ("lingua", "ru"),
    "sv": ("lingua", "sv"),  "da": ("lingua", "da"),  "pt": ("lingua", "pt"),
    "us": ("paese",  "US"),  "gb": ("paese",  "GB"),
}


def cerca_persona_tmdb(nome: str) -> dict:
    """
    Risolve un nome ("Brad Pitt") sulla persona TMDb piu' rilevante.
    Restituisce {"id": int, "nome": str} oppure {} se non la trova.

    In cache come tutto il resto: i nomi che la gente scrive si ripetono
    moltissimo, e questa e' una chiamata di rete come le altre.
    """
    nome = (nome or "").strip()
    if not TMDB_API_KEY or len(nome) < 3:
        return {}
    return cached_call(f"persona:cerca:v1:{nome.lower()}",
                       lambda: _cerca_persona_tmdb_uncached(nome)) or {}


def _cerca_persona_tmdb_uncached(nome: str) -> dict:
    try:
        r = requests.get(
            "https://api.themoviedb.org/3/search/person",
            params={"api_key": TMDB_API_KEY, "query": nome,
                    "language": "it-IT", "include_adult": "false"},
            timeout=5,
        )
        for item in (r.json().get("results") or []):
            if item.get("adult"):
                continue
            if item.get("id") and item.get("name"):
                return {"id": item["id"], "nome": item["name"]}
    except Exception:
        pass
    return {}


def _risultati_persona_tv(persona_id: int, page: int = 1, limit: int = 20) -> dict:
    """
    Serie di una persona.

    ⚠️ PERCHE' UNA STRADA SEPARATA DAI FILM. /discover/movie accetta
    with_people, /discover/tv no: per le serie l'unica fonte sono i crediti
    della persona (/person/{id}?append_to_response=tv_credits), che
    get_person_detail recupera e tiene gia' in cache. Niente chiamata nuova,
    ma nemmeno la possibilita' di combinare genere o piattaforma: la lista
    e' quella, ordinata per popolarita'. Chi chiama deve dirlo all'utente.
    """
    dati = get_person_detail(persona_id) or {}
    tutte = [t for t in (dati.get("tvs") or []) if t.get("tmdb_id") and t.get("poster_url")]
    inizio = max(0, (page - 1) * limit)
    fetta = tutte[inizio:inizio + limit]
    return {
        "results": [{
            "tmdb_id":      t["tmdb_id"],
            "title":        t.get("title") or "",
            "poster_url":   t.get("poster_url") or "",
            "backdrop_url": "",
            "vote_average": t.get("vote") or 0,
            "vote_count":   0,
            "bayes_rating": None,
            "release_date": t.get("year") or "",
            "overview":     "",
            "content_type": "tv",
        } for t in fetta],
        "total": len(tutte),
        "page":  page,
    }


def _scopri_results_live(
    tipo: str = "film",
    genere: str = "",
    mood: str = "",
    piattaforma: str = "",
    anno: str = "",
    voto: str = "",
    page: int = 1,
    limit: int = 20,
    provider_id: int | None = None,
    decennio: str = "",
    persona_id: int | None = None,
    paese: str = "",
) -> dict:
    """
    Risultati per la pagina /scopri con filtri combinabili.
    Usa TMDb /discover con i parametri giusti.
    Ritorna: {"results": [...], "total": int, "page": int}

    ⚠️ Questa e' la versione che PARLA CON TMDb. I chiamanti usano
    get_scopri_results, che ci mette davanti una cache. Chiamare questa
    direttamente significa pagare la rete ogni volta.
    """
    if not TMDB_API_KEY:
        return {"results": [], "total": 0, "page": 1}

    import datetime
    today = datetime.date.today()

    is_tv = tipo == "serie"
    endpoint = "tv" if is_tv else "movie"

    params = {
        "api_key":          TMDB_API_KEY,
        "language":         "it-IT",
        "sort_by":          "popularity.desc",
        "vote_count.gte":   50,
        "page":             page,   # sovrascritto nel ciclo di fetch piu' sotto
        "watch_region":     "IT",
    }

    # Genere
    if genere and not mood:
        gmap = GENRE_MAP_TV if is_tv else GENRE_MAP_MOVIE
        genre_id = gmap.get(genere.lower())
        if genre_id:
            params["with_genres"] = genre_id

    # Mood → generi caratterizzanti (OR) + esclusioni
    if mood:
        mood_genres = MOOD_GENRES.get(mood.lower(), {})
        gids = mood_genres.get("tv" if is_tv else "movie", [])
        if gids:
            # Si usano TUTTI i generi della lista, non piu' solo i primi due:
            # ora la lista contiene gia' soltanto generi caratterizzanti.
            params["with_genres"] = "|".join(str(g) for g in gids)
            # "exclude_tv" e' opzionale: serve solo dove le esclusioni per le
            # serie devono differire da quelle dei film (vedi "spaventoso").
            excl = mood_genres.get("exclude_tv" if is_tv else "exclude") \
                or mood_genres.get("exclude", [])
            if excl:
                params["without_genres"] = ",".join(str(g) for g in excl)
        # Un mood e' una pagina editoriale, non un catalogo: si alza l'asticella
        # per non riempirla di uscite recenti senza riscontro.
        params["vote_count.gte"] = max(params.get("vote_count.gte", 50), 150)

    # Piattaforma
    # provider_id (override diretto) ha priorità: lo passano le pagine
    # /piattaforma/{slug}, che forniscono l'ID TMDb corretto da PLATFORM_SLUGS
    # bypassando PLATFORM_MAP (mappa parziale a 6 voci con slug diversi,
    # es. 'prime' vs 'prime-video', e priva di now/raiplay/sky-go/ecc.).
    if provider_id:
        params["with_watch_providers"] = provider_id
        params["with_watch_monetization_types"] = "flatrate"
    elif piattaforma:
        pid = PLATFORM_MAP.get(piattaforma.lower())
        if pid:
            params["with_watch_providers"] = pid
            params["with_watch_monetization_types"] = "flatrate"

    # Anno
    date_field_gte = "first_air_date.gte" if is_tv else "primary_release_date.gte"
    date_field_lte = "first_air_date.lte" if is_tv else "primary_release_date.lte"

    # ⚠️ Il decennio vince sul filtro "anno". Sono la stessa dimensione
    # espressa in due modi: applicarli insieme darebbe un intervallo vuoto
    # (uscito dopo il 2025 E prima del 1999).
    decennio_inizio = 0
    if decennio:
        try:
            decennio_inizio = int(str(decennio)[:4])
        except (TypeError, ValueError):
            decennio_inizio = 0
        if not (1900 <= decennio_inizio <= 2100):
            decennio_inizio = 0

    if decennio_inizio:
        params[date_field_gte] = f"{decennio_inizio}-01-01"
        params[date_field_lte] = f"{decennio_inizio + 9}-12-31"
        # Stessa asticella dei classici: un decennio chiuso e' un periodo
        # storico, non il catalogo corrente, e senza soglia si riempie di
        # titoli che nessuno ha visto.
        params["vote_count.gte"] = max(params.get("vote_count.gte", 50), 200)
    elif anno == "recenti":
        params[date_field_gte] = (today - datetime.timedelta(days=180)).isoformat()
    elif anno == "anno":
        params[date_field_gte] = (today - datetime.timedelta(days=365)).isoformat()
    elif anno == "classici":
        params[date_field_lte] = "2000-12-31"
        params["vote_count.gte"] = 200

    # Nazionalita'
    chiave_paese = PAESE_TMDB.get((paese or "").lower())
    if chiave_paese:
        quale, valore = chiave_paese
        if quale == "lingua":
            params["with_original_language"] = valore
        else:
            params["with_origin_country"] = valore
        # Un cinema nazionale ha bacini di voto piu' piccoli di quello
        # americano: con la soglia ordinaria resterebbero quattro titoli.
        params["vote_count.gte"] = min(params.get("vote_count.gte", 50), 25)

    # Persona (attore o regista). with_people prende sia il cast sia la
    # troupe, quindi una sola chiave copre "con Brad Pitt" e "di Tarantino".
    # ⚠️ Vale solo per i film: /discover/tv non ha with_people, e il lato
    # serie passa da _risultati_persona_tv (vedi la nota li' sopra).
    if persona_id and not is_tv:
        params["with_people"] = int(persona_id)
        # La filmografia di una persona e' un insieme piccolo: con la soglia
        # ordinaria, sommata a un genere, resterebbe spesso vuota.
        params["vote_count.gte"] = min(params.get("vote_count.gte", 50), 20)

    # Voto minimo. La soglia va a TMDb cosi' com'e'; il riequilibrio per
    # numero di voti (media bayesiana) avviene dopo, sui risultati.
    soglia = VOTO_THRESHOLDS.get(normalize_voto(voto))
    if soglia:
        params["vote_average.gte"] = soglia

    # Senza filtro voto il comportamento resta quello di prima: UNA chiamata
    # TMDb, nessun calcolo aggiuntivo. Le pagine extra si pagano solo quando
    # servono davvero.
    tmdb_pages = _SCOPRI_TMDB_PAGES if soglia else 1
    bayes_m    = _BAYES_M_TV if is_tv else _BAYES_M_MOVIE

    try:
        results = []
        total   = 0

        for i in range(tmdb_pages):
            if len(results) >= limit:
                break  # la prima pagina e' bastata: niente seconda chiamata

            params["page"] = (page - 1) * tmdb_pages + 1 + i
            r = requests.get(
                f"https://api.themoviedb.org/3/discover/{endpoint}",
                params=params,
                timeout=8
            )
            data = r.json()
            raw  = data.get("results", [])

            if i == 0:
                # total diviso per le pagine TMDb consumate a ogni pagina
                # mostrata, altrimenti la paginazione promette pagine che non
                # esistono (il chiamante fa `page * 20 < total`).
                total = min(data.get("total_results", 0), 500) // tmdb_pages
            if not raw:
                break

            # Strategia D: iteriamo su tutti i raw fino a `limit` titoli leggibili
            # (con `[:limit]` perdevamo titoli quando i primi N erano non-latini).
            for item in raw:
                if len(results) >= limit:
                    break
                pp = item.get("poster_path","")
                bp = item.get("backdrop_path","")
                # Filtro titoli non leggibili (devanagari, hangul, kanji, arabo,
                # cirillico, tailandese, ecc.) — vedi pick_readable_title.
                title = pick_readable_title(item, "tv" if is_tv else "movie")
                if not title or not pp:
                    continue
                # Secondo setaccio: la media pesata deve reggere la soglia.
                # Taglia i titoli con media alta e pochi votanti.
                wr = None
                if soglia:
                    wr = bayesian_rating(
                        item.get("vote_average", 0),
                        item.get("vote_count", 0),
                        bayes_m,
                    )
                    if wr < soglia:
                        continue
                results.append({
                    "tmdb_id":      item.get("id"),
                    "title":        title,
                    # w185 (era w300): le card della griglia /scopri sono renderizzate
                    # a 100-180px max, w185 mantiene qualità visiva con peso 30-40% inferiore.
                    # Cruciale per LCP: 92+ poster sulla pagina, ogni KB risparmiato è LCP più veloce.
                    "poster_url":   f"https://image.tmdb.org/t/p/w185{pp}" if pp else "",
                    "backdrop_url": f"https://image.tmdb.org/t/p/w780{bp}" if bp else "",
                    # Resta la media TMDb: e' il numero che l'utente riconosce.
                    # La bayesiana filtra, non si mostra.
                    "vote_average": round(item.get("vote_average",0),1),
                    "vote_count":   item.get("vote_count",0),
                    # Solo per diagnosi/taratura di m: nessun template lo usa.
                    "bayes_rating": round(wr, 2) if wr is not None else None,
                    "release_date": item.get("release_date","") or item.get("first_air_date",""),
                    "overview":     (item.get("overview","") or "")[:200],
                    "content_type": "tv" if is_tv else "movie",
                })

        return {"results": results, "total": total, "page": page}

    except Exception:
        return {"results": [], "total": 0, "page": page}


# ═══════════════════════════════════════════════════════════════════════════
# Cache di /scopri
#
# Perche' serve: _scopri_results_live chiamava TMDb a OGNI invocazione, e con
# il filtro voto attivo sono due chiamate (_SCOPRI_TMDB_PAGES). /scopri e' la
# schermata dove si cambiano filtri in continuazione, e le combinazioni si
# ripetono moltissimo fra utenti diversi: "Netflix + commedia, pagina 1" la
# chiedono tutti. Erano chiamate identiche pagate ogni volta da capo.
#
# ⚠️ SI RESTITUISCONO SEMPRE COPIE, e non e' una precauzione teorica:
# get_novita_piattaforma qui sotto fa `titoli.sort(...)` sulla lista che
# riceve. Senza copia quel sort riordinerebbe la lista DENTRO la cache, e la
# griglia di /scopri — che vuole l'ordine per popolarita' — comincerebbe a
# mostrare i risultati ordinati per data di uscita. Un danno silenzioso su
# una pagina che non c'entra niente, difficilissimo da ricondurre alla cache.
# ═══════════════════════════════════════════════════════════════════════════

import threading as _scopri_threading

_scopri_cache: dict = {}
_SCOPRI_TTL = 3 * 3600      # secondi: la popolarita' TMDb si muove piano
_SCOPRI_MAX = 500           # voci: ~20 titoli l'una, qualche MB in tutto
_scopri_lock = _scopri_threading.Lock()


def _scopri_copia(dati: dict) -> dict:
    """Copia superficiale ma abbastanza profonda: il dizionario esterno, la
    lista e ogni titolo. Sono una ventina di dizionari piccoli, costa niente
    rispetto a una chiamata di rete."""
    return {
        "results": [dict(t) for t in (dati.get("results") or [])],
        "total":   dati.get("total", 0),
        "page":    dati.get("page", 1),
        # ⚠️ Senza questa riga il nome risolto della persona veniva buttato
        # via dalla copia e la pagina non poteva dire "con Brad Pitt".
        "persona": dati.get("persona", ""),
        "solo_persona": dati.get("solo_persona", False),
    }


def get_scopri_results(
    tipo: str = "film",
    genere: str = "",
    mood: str = "",
    piattaforma: str = "",
    anno: str = "",
    voto: str = "",
    page: int = 1,
    limit: int = 20,
    provider_id: int | None = None,
    decennio: str = "",
    persona: str = "",
    paese: str = "",
) -> dict:
    """
    Come _scopri_results_live, ma con una cache di tre ore davanti.

    `decennio` e' l'anno di inizio ("1990"); `persona` e' un NOME, che qui
    viene risolto su TMDb. Chi chiama non deve sapere niente degli id.

    In piu' rispetto a prima, la risposta puo' contenere:
      persona        il nome canonico risolto ("brad pitt" -> "Brad Pitt")
      solo_persona   True quando il filtro persona ha dovuto escludere gli
                     altri filtri (serie TV: vedi _risultati_persona_tv)
    """
    import time as _t
    import datetime as _dt

    persona_id = 0
    persona_nome = ""
    if persona:
        trovata = cerca_persona_tmdb(persona)
        if trovata:
            persona_id = trovata.get("id") or 0
            persona_nome = trovata.get("nome") or ""

    # ⚠️ La data fa parte della chiave. I filtri anno ("recenti", "anno")
    # sono relativi a OGGI: senza la data in chiave, una voce salvata ieri
    # risponderebbe a una domanda diversa da quella che le viene fatta.
    # ⚠️ decennio e persona DEVONO stare nella chiave. Senza, due richieste
    # diverse ("anni 90" e "anni 70") si leggerebbero la stessa voce salvata.
    chiave = (
        _dt.date.today().isoformat(),
        tipo, genere, mood, piattaforma, anno, voto, page, limit, provider_id,
        decennio, persona_id, paese,
    )

    adesso = _t.time()
    with _scopri_lock:
        voce = _scopri_cache.get(chiave)
        if voce and (adesso - voce["quando"]) < _SCOPRI_TTL:
            return _scopri_copia(voce["dati"])

    if persona_id and tipo == "serie":
        # Le serie non si possono filtrare per persona su /discover: si passa
        # dai crediti, che pero' non sanno combinare genere o piattaforma.
        # Lo si dichiara con solo_persona invece di far finta di niente.
        dati = _risultati_persona_tv(persona_id, page=page, limit=limit)
        dati["solo_persona"] = bool(genere or mood or piattaforma or anno or voto or decennio or paese)
    else:
        dati = _scopri_results_live(
            tipo=tipo, genere=genere, mood=mood, piattaforma=piattaforma,
            anno=anno, voto=voto, page=page, limit=limit, provider_id=provider_id,
            decennio=decennio, persona_id=persona_id or None, paese=paese,
        )
    dati["persona"] = persona_nome

    # ⚠️ Non si mette in cache una risposta vuota. _scopri_results_live
    # restituisce {"results": []} anche quando TMDb e' irraggiungibile o va in
    # errore: salvarla significherebbe inchiodare per tre ore una pagina vuota
    # a causa di un singolo momento storto della rete.
    if dati.get("results"):
        with _scopri_lock:
            if len(_scopri_cache) >= _SCOPRI_MAX:
                # Si buttano prima gli scaduti; se non bastano, si svuota.
                # Una cache che riparte da zero costa qualche chiamata in
                # piu', una che cresce senza fine costa il processo.
                for k, v in list(_scopri_cache.items()):
                    if (adesso - v["quando"]) >= _SCOPRI_TTL:
                        _scopri_cache.pop(k, None)
                if len(_scopri_cache) >= _SCOPRI_MAX:
                    _scopri_cache.clear()
            _scopri_cache[chiave] = {"dati": dati, "quando": adesso}

    return _scopri_copia(dati)



# ═══════════════════════════════════════════════════════════════════════════
# Usciti di recente, per piattaforma
#
# ⚠️ NON sono "le novità del catalogo". TMDb non sa QUANDO un titolo è
# arrivato su una piattaforma, sa solo quando è uscito: quindi qui ci sono i
# titoli usciti di recente che ORA si trovano su quella piattaforma. Un film
# di gennaio arrivato su Netflix a ottobre risulta vecchio. È il limite della
# fonte dati, ed è il motivo per cui la sezione si chiama "Usciti di recente"
# e non "Novità su Netflix", che prometterebbe un'altra cosa.
# ═══════════════════════════════════════════════════════════════════════════

NOVITA_PIATTAFORME = [
    ("netflix",   "Netflix"),
    ("prime",     "Prime Video"),
    ("disney",    "Disney+"),
    ("apple",     "Apple TV+"),
    ("now",       "NOW"),
    ("paramount", "Paramount+"),
]

# Cache in memoria, una voce per piattaforma.
# ⚠️ Per PIATTAFORMA e non per l'intera risposta: se una delle sei chiamate
# fallisce, le altre cinque restano valide invece di invalidare tutto.
_novita_cache: dict = {}

# Sotto questa soglia la striscia sembra rotta invece che corta, e si allarga
# il periodo per riempirla.
_NOVITA_SOGLIA = 6


def get_novita_piattaforma(slug: str, tipo: str = "film", limit: int = 10,
                           ttl_ore: int = 24) -> list:
    """
    Gli ultimi usciti disponibili su una piattaforma.

    Cache di 24 ore: le uscite non cambiano di ora in ora, e con sei
    piattaforme per due tipi una cache corta significherebbe decine di
    chiamate TMDb al giorno per nulla.
    """
    import time

    chiave = f"{slug}:{tipo}"
    voce = _novita_cache.get(chiave)
    if voce and (time.time() - voce["quando"]) < ttl_ore * 3600:
        return voce["dati"]

    try:
        def _cerca(periodo: str) -> list:
            r = get_scopri_results(
                tipo=tipo,
                piattaforma=slug,
                # ⚠️ Solo valori che il motore riconosce — "recenti", "anno",
                # "classici": inventarne uno nuovo darebbe zero risultati in
                # silenzio, senza errore.
                anno=periodo,
                page=1,
                limit=max(limit, 20),
            )
            return (r or {}).get("results") or []

        titoli = _cerca("recenti")

        # ⚠️ Piattaforme con cataloghi piccoli — Apple TV+ e Paramount+ —
        # restituiscono due o tre titoli, e una striscia con due card sembra
        # un errore invece di una lista corta. Si allarga il periodo finché
        # non si riempie.
        #
        # NON si cambia l'etichetta: restano comunque "le uscite più recenti
        # di quella piattaforma", che è vero anche risalendo indietro. Un
        # "ultimi 12 mesi" accanto al nome aggiungerebbe rumore proprio sulle
        # strisce che si guardano meno, in fondo alla pagina.
        if len(titoli) < _NOVITA_SOGLIA:
            visti = {t.get("tmdb_id") for t in titoli}
            for periodo in ("anno", "classici"):
                for t in _cerca(periodo):
                    if t.get("tmdb_id") not in visti:
                        visti.add(t.get("tmdb_id"))
                        titoli.append(t)
                if len(titoli) >= limit:
                    break

        # Ordinati per data di uscita, i più nuovi davanti. Il motore ordina
        # per popolarità, che qui metterebbe in cima i titoli più vecchi e
        # conosciuti — l'opposto di quello che la sezione promette.
        titoli.sort(key=lambda t: (t.get("release_date") or ""), reverse=True)
        titoli = titoli[:limit]

    except Exception:
        # Una piattaforma che fallisce non deve svuotare le altre: si
        # restituisce l'ultima versione buona, se c'è.
        return voce["dati"] if voce else []

    _novita_cache[chiave] = {"dati": titoli, "quando": time.time()}
    return titoli


def get_novita_tutte(tipo: str = "film", limit: int = 10) -> list:
    """Tutte le piattaforme, saltando quelle rimaste senza titoli."""
    fuori = []
    for slug, etichetta in NOVITA_PIATTAFORME:
        titoli = get_novita_piattaforma(slug, tipo=tipo, limit=limit)
        if titoli:
            fuori.append({
                "slug": slug,
                "etichetta": etichetta,
                "titoli": titoli,
            })
    return fuori


# Configurazione strip per /scopri — ordinate per engagement
SCOPRI_STRIPS = [
    {"id": "thriller",     "label": "Thriller",          "emoji": "🔪", "genre_movie": 53,    "genre_tv": 9648},
    {"id": "azione",       "label": "Azione",            "emoji": "💥", "genre_movie": 28,    "genre_tv": 10759},
    {"id": "commedia",     "label": "Commedia",          "emoji": "😄", "genre_movie": 35,    "genre_tv": 35},
    {"id": "horror",       "label": "Horror",            "emoji": "👻", "genre_movie": 27,    "genre_tv": 9648},
    {"id": "dramma",       "label": "Dramma",            "emoji": "🎭", "genre_movie": 18,    "genre_tv": 18},
    {"id": "fantascienza", "label": "Fantascienza",      "emoji": "🚀", "genre_movie": 878,   "genre_tv": 10765},
    {"id": "romantico",    "label": "Romantico",         "emoji": "❤️", "genre_movie": 10749, "genre_tv": 10749},
    {"id": "animazione",   "label": "Animazione",        "emoji": "🎨", "genre_movie": 16,    "genre_tv": 16},
    {"id": "crimine",      "label": "Crimine",           "emoji": "🕵️", "genre_movie": 80,    "genre_tv": 80},
    {"id": "documentario", "label": "Documentario",      "emoji": "🎥", "genre_movie": 99,    "genre_tv": 99},
]


def _fetch_strip(strip_cfg: dict, tipo: str, limit: int = 12) -> list:
    """Carica una singola strip di contenuti da TMDb."""
    if not TMDB_API_KEY:
        return []
    is_tv    = tipo == "serie"
    endpoint = "tv" if is_tv else "movie"
    genre_id = strip_cfg["genre_tv"] if is_tv else strip_cfg["genre_movie"]
    try:
        r = requests.get(
            f"https://api.themoviedb.org/3/discover/{endpoint}",
            params={
                "api_key":        TMDB_API_KEY,
                "language":       "it-IT",
                "sort_by":        "popularity.desc",
                "with_genres":    genre_id,
                "vote_count.gte": 100,
                "watch_region":   "IT",
            },
            timeout=6
        )
        results = []
        # Strategia D: iteriamo finché non raggiungiamo `limit` titoli leggibili
        for item in r.json().get("results", []):
            if len(results) >= limit:
                break
            # Filtro contenuti per adulti (difensivo)
            if _is_adult_content(item):
                continue
            pp = item.get("poster_path","")
            # Strategia D: titolo leggibile (latino)
            title = pick_readable_title(item, "tv" if is_tv else "movie")
            if not title or not pp:
                continue
            results.append({
                "tmdb_id":      item.get("id"),
                "title":        title,
                # w185 (era w300): cards strip mostrate a ~100px su mobile.
                "poster_url":   f"https://image.tmdb.org/t/p/w185{pp}",
                "vote_average": round(item.get("vote_average",0),1),
                "release_date": item.get("release_date","") or item.get("first_air_date",""),
                "content_type": "tv" if is_tv else "movie",
            })
        return results
    except Exception:
        return []


def get_scopri_strips(tipo: str = "film") -> list:
    """
    Carica tutte le strip in parallelo con deduplicazione globale —
    ogni titolo appare in una sola strip (la più rilevante per popolarità).
    """
    from concurrent.futures import ThreadPoolExecutor, as_completed

    # Fetch parallelo — ogni strip chiede più titoli per compensare la dedup
    with ThreadPoolExecutor(max_workers=6) as ex:
        futures = {
            ex.submit(_fetch_strip, s, tipo, 20): s  # 20 invece di 12
            for s in SCOPRI_STRIPS
        }
        results_map = {}
        for fut in as_completed(futures):
            strip_cfg = futures[fut]
            try:
                results_map[strip_cfg["id"]] = fut.result()
            except Exception:
                results_map[strip_cfg["id"]] = []

    # Deduplicazione globale — ogni tmdb_id appare solo nella prima strip
    seen_ids = set()
    strips = []
    for s in SCOPRI_STRIPS:
        raw = results_map.get(s["id"], [])
        unique = []
        for item in raw:
            tid = item.get("tmdb_id")
            if tid and tid not in seen_ids:
                seen_ids.add(tid)
                unique.append(item)
            if len(unique) >= 12:
                break
        if unique:
            strips.append({
                "id":    s["id"],
                "label": s["label"],
                "emoji": s["emoji"],
                "cards": unique,
            })

    return strips



def get_similar_movies_tmdb(tmdb_id: int, limit: int = 6) -> list:
    """
    Recupera film simili via TMDb /movie/{id}/similar.
    Usato come fallback quando l'algoritmo principale non trova risultati.
    """
    if not TMDB_API_KEY or not tmdb_id:
        return []
    try:
        r = requests.get(
            f"https://api.themoviedb.org/3/movie/{tmdb_id}/similar",
            params={"api_key": TMDB_API_KEY, "language": "it-IT",
                "include_adult":  "false",
            },
            timeout=5
        )
        results = []
        # Strategia D: iteriamo tutti i risultati e fermiamo a `limit` leggibili
        for item in r.json().get("results", []):
            if len(results) >= limit:
                break
            # Filtro contenuti per adulti (difensivo)
            if _is_adult_content(item):
                continue
            pp = item.get("poster_path","")
            # Strategia D: titolo leggibile (latino)
            title = pick_readable_title(item, "movie")
            if not title:
                continue
            results.append({
                "title":        title,
                "poster_url":   f"https://image.tmdb.org/t/p/w342{pp}" if pp else "",
                "tmdb_id":      item.get("id"),
                "vote_average": round(item.get("vote_average",0),1),
                "overview":     (item.get("overview","") or "")[:200],
                "is_fallback":  True,
            })
        return results
    except Exception:
        return []


def get_popular_by_genre_tmdb(genre_id: int, content_type: str = "movie", limit: int = 6) -> list:
    """
    Recupera titoli popolari di un genere via TMDb /discover.
    Usato come fallback finale garantito.
    """
    if not TMDB_API_KEY:
        return []
    endpoint = "tv" if content_type == "tv" else "movie"
    try:
        r = requests.get(
            f"https://api.themoviedb.org/3/discover/{endpoint}",
            params={
                "api_key":        TMDB_API_KEY,
                "language":       "it-IT",
                "sort_by":        "popularity.desc",
                "with_genres":    genre_id,
                "vote_count.gte": 500,
                "watch_region":   "IT",
            },
            timeout=5
        )
        results = []
        # Strategia D: iteriamo su TUTTI i risultati (max 20 di default da TMDb)
        # e ci fermiamo a `limit` titoli leggibili. Senza questo, il filtro
        # potrebbe lasciare meno risultati del previsto (es. limit=6 ma 2 dei
        # primi 6 erano non-latini → solo 4 titoli in feed).
        for item in r.json().get("results", []):
            if len(results) >= limit:
                break
            # Filtro contenuti per adulti (difensivo)
            if _is_adult_content(item):
                continue
            pp = item.get("poster_path","")
            # Strategia D: titolo leggibile (latino)
            title = pick_readable_title(item, content_type)
            if not title:
                continue
            results.append({
                "title":        title,
                "poster_url":   f"https://image.tmdb.org/t/p/w342{pp}" if pp else "",
                "tmdb_id":      item.get("id"),
                "vote_average": round(item.get("vote_average",0),1),
                "overview":     (item.get("overview","") or "")[:200],
                "is_fallback":  True,
            })
        return results
    except Exception:
        return []

# Mappa ID piattaforma TMDb → nome + colore brand
# ── Configurazione affiliati ──────────────────────────────────────────────
# Inserisci i tuoi tag/ID affiliazione nelle variabili d'ambiente su Render:
#   AFFILIATE_AMAZON   = il_tuo_tag (es. cosaguardo-21)
#   AFFILIATE_AWIN_ID  = il_tuo_id_awin (es. 123456)
#   AFFILIATE_APPLE    = il_tuo_token_apple
# Se non configurati, i link puntano direttamente alle piattaforme (no commissione).

# ── clickref: da QUALE pagina e' partito il clic ───────────────────────────
# Awin lo riporta nei report accanto a ogni transazione. Finora sapevamo
# quanti clic arrivavano, non da dove: con questo si scopre quali schede
# convertono davvero, e quindi su cosa vale la pena lavorare.
#
# ⚠️ NIENTE DATI PERSONALI QUI DENTRO, MAI. Il clickref viaggia nell'URL e
# finisce nei report dell'advertiser, cioe' fuori da casa nostra. Un id TMDb
# identifica un titolo, non una persona: va bene. Un id utente, una email o
# un identificativo di sessione no, in nessun caso e per nessun motivo.
def _awin_clickref(tmdb_id=None, title: str = "") -> str:
    """Etichetta corta e stabile per capire da dove arriva il clic."""
    if tmdb_id:
        # "t299534" — compatto, univoco, e si risale al titolo quando serve.
        try:
            return f"t{int(tmdb_id)}"
        except (TypeError, ValueError):
            pass
    if title:
        # Ripiego quando l'id non c'e' (ricerca, strisce). Solo caratteri
        # sicuri in un URL, e corto: Awin tronca le etichette lunghe.
        #
        # ⚠️ Non basta `isalnum()`: per Python la "è" di "C'è ancora domani" e'
        # alfanumerica, e finirebbe cosi' com'e' dentro un URL. Il browser la
        # percentualizza, il report dell'advertiser mostra una cosa illeggibile
        # e nel caso peggiore l'etichetta si rompe.
        #
        # Si traslittera invece di buttarla via: "è" → "e", non "-". Altrimenti
        # "C'e' ancora domani" diventerebbe "c-ancora-domani", che nel report
        # non si riconosce — e un'etichetta illeggibile vale quanto nessuna.
        import unicodedata
        piatto = (
            unicodedata.normalize("NFKD", title.lower())
            .encode("ascii", "ignore")
            .decode("ascii")
        )
        pulito = "".join(c if c.isalnum() else "-" for c in piatto)
        while "--" in pulito:
            pulito = pulito.replace("--", "-")
        return pulito.strip("-")[:40] or ""
    return ""


def _con_clickref(url: str, ref: str) -> str:
    """Infila il clickref in un link Awin.

    ⚠️ I link forniti dal program manager finiscono gia' con `clickref=`
    VUOTO. Aggiungerne un altro in coda creerebbe due parametri uguali, e
    quale dei due vinca lo decide il loro server: si riempie quello che c'e'
    invece di accodarne un secondo.
    """
    if not url or not ref:
        return url
    if "clickref=" in url:
        prima, dopo = url.split("clickref=", 1)
        coda = dopo.split("&", 1)
        resto = ("&" + coda[1]) if len(coda) > 1 else ""
        return f"{prima}clickref={ref}{resto}"
    sep = "&" if "?" in url else "?"
    return f"{url}{sep}clickref={ref}"


# ── ascsubtag: lo stesso mestiere del clickref, ma per Amazon ─────────────
# Amazon Associates riporta questo valore accanto a ogni ordine, esattamente
# come Awin fa col clickref. Senza, di Amazon sappiamo quanto incassiamo ma non
# da QUALE pagina: e' il dato che serve per capire su cosa vale la pena
# lavorare, e per Awin ce l'abbiamo gia' da un pezzo.
#
# ⚠️ Vale la stessa identica regola del clickref: NIENTE DATI PERSONALI.
# Viaggia nell'URL e finisce nei report di Amazon, cioe' fuori da casa nostra.
# Un id TMDb identifica un titolo, non una persona. Un id utente, una email o
# un identificativo di sessione non ci entrano, in nessun caso.
#
# `posto` dice da DOVE si e' partiti (scheda di un titolo, pagina piattaforma,
# invito alla prova Prime): due clic sullo stesso film da due punti diversi
# vanno distinti, altrimenti il report dice solo "Amazon" e siamo al punto di
# prima.
def _amazon_ascsubtag(posto: str, tmdb_id=None, title: str = "") -> str:
    etichetta = _awin_clickref(tmdb_id, title)
    if posto and etichetta:
        return f"{posto}-{etichetta}"
    return posto or etichetta or ""


def _con_ascsubtag(url: str, valore: str) -> str:
    """Aggiunge ascsubtag a un URL Amazon. Non lo duplica se c'e' gia'."""
    if not url or not valore or "ascsubtag=" in url:
        return url
    sep = "&" if "?" in url else "?"
    return f"{url}{sep}ascsubtag={valore}"


def _build_affiliate_link(provider_name: str, title: str = "", tmdb_id: int = None) -> str:
    """
    Costruisce link affiliato per la piattaforma.
    Se il tag affiliato non è configurato, restituisce stringa vuota
    (in quel caso si usa il link JustWatch di default).
    """
    import urllib.parse

    title_enc = urllib.parse.quote_plus(title) if title else ""

    # ── Amazon Associates — Prime Video (tutte le varianti) ────────────────
    # TMDb usa nomi diversi per Amazon a seconda del paese/sottoscrizione:
    #   - "Prime Video" (id 9, 119)
    #   - "Amazon Video" (id 10) — noleggio/acquisto
    #   - "Amazon Prime Video" (id 119, 9) — abbonamento principale
    #   - "Amazon Prime Video with Ads" (id 1796) — abbonamento con pubblicità
    # Il check qui sotto cattura tutte le varianti ("Amazon" o "Prime Video" nel nome).
    amazon_tag = os.environ.get("AFFILIATE_AMAZON", "")
    if amazon_tag:
        pn_lower = (provider_name or "").lower()
        is_amazon = ("amazon" in pn_lower) or ("prime video" in pn_lower)
        if is_amazon:
            # Link di ricerca Amazon con tag affiliato
            return _con_ascsubtag(
                f"https://www.amazon.it/s?k={title_enc}&i=instant-video&tag={amazon_tag}",
                _amazon_ascsubtag("scheda", tmdb_id, title),
            )

    # ── Apple TV+ — Apple Performance Partners (Partnerize) ────────────────
    # Formato ufficiale: https://geo.tv.apple.com/<region>/<path>?at=<token>&ct=<campaign>
    # Il dominio geo.tv.apple.com fa redirect automatico al market dell'utente.
    # ct = campaign token (max 40 char, no '?', '!', '&') — utile per tracking.
    # ⚠️ Vale per ENTRAMBI i nomi Apple. Il programma Apple paga soprattutto
    # su noleggi e acquisti, che sono esattamente le righe del negozio
    # "Apple TV": lasciare qui il solo "Apple TV+" avrebbe tolto il link
    # affiliato proprio a quelle, come effetto collaterale della correzione del
    # nome qui sopra.
    #
    # ⚠️ Verificato l'11/11: AFFILIATE_APPLE NON e' impostata in produzione. Su
    # /api/v1/detail/movie/299534 la riga Apple esce con "affiliato": false e
    # col link di ricerca normale. Finche' resta cosi' questo ramo non scatta
    # mai e i clic verso Apple non rendono niente.
    apple_token = os.environ.get("AFFILIATE_APPLE", "")
    if provider_name in ("Apple TV+", "Apple TV") and apple_token:
        return (
            f"https://geo.tv.apple.com/it/search?term={title_enc}"
            f"&at={apple_token}&ct=cosaguardo_recs"
        )

    # ── Awin — solo programmi davvero disponibili su Awin Italia ───────────
    # Nota: Disney+, Paramount+ e Netflix NON hanno programma Awin IT,
    # per quei provider si usa JustWatch come fallback automatico.
    awin_id = os.environ.get("AFFILIATE_AWIN_ID", "")
    if awin_id:
        # Mappa provider → (env var con merchant ID, URL destinazione)
        # I merchant ID si trovano sul pannello Awin dopo l'approvazione
        # del programma (vedi anche env vars AWIN_MID_NOW / AWIN_MID_TIMVISION).
        awin_programs = {
            "NOW":       (os.environ.get("AWIN_MID_NOW", ""),       "https://www.nowtv.it/"),
            "NOW TV":    (os.environ.get("AWIN_MID_NOW", ""),       "https://www.nowtv.it/"),
            # Sky Go non è un prodotto acquistabile a sé (serve un abbonamento Sky):
            # per chi NON è cliente Sky, il modo per guardare quel contenuto è NOW,
            # quindi indirizziamo i click di Sky Go allo stesso programma Awin di NOW.
            "Sky Go":    (os.environ.get("AWIN_MID_NOW", ""),       "https://www.nowtv.it/"),
            "TIMVISION": (os.environ.get("AWIN_MID_TIMVISION", ""), "https://www.timvision.it/"),
            "DAZN":      (os.environ.get("AWIN_MID_DAZN", ""),      "https://www.dazn.com/it-IT/"),
        }
        if provider_name in awin_programs:
            ref = _awin_clickref(tmdb_id, title)

            # ⚠️ LINK UFFICIALI del program manager: quando ci sono vincono sul
            # link costruito a mano. Sono legati a una creativita' precisa ed
            # e' su quelli che l'advertiser fa l'attribuzione.
            #
            # ⚠️ Qui va il link alla HOME della piattaforma, NON quello di una
            # promozione. Sulle schede l'utente sta cercando dove vedere un
            # titolo: mandarlo su un'offerta bundle vuol dire farlo atterrare
            # su una cosa che non c'entra. I link promozionali hanno senso
            # dove la domanda e' "quale abbonamento prendo", non qui.
            #
            # Stanno in variabile d'ambiente perche' li cambia il partner, non
            # noi: cosi' si aggiornano senza un deploy.
            link_ufficiali = {
                "TIMVISION": os.environ.get("AWIN_LINK_TIMVISION", ""),
                "NOW":       os.environ.get("AWIN_LINK_NOW", ""),
                "DAZN":      os.environ.get("AWIN_LINK_DAZN", ""),
            }
            ufficiale = link_ufficiali.get(provider_name, "").strip()
            if ufficiale:
                return _con_clickref(ufficiale, ref)

            mid, dest_url = awin_programs[provider_name]
            if mid:
                dest_enc = urllib.parse.quote_plus(dest_url)
                return _con_clickref(
                    f"https://www.awin1.com/cread.php?awinmid={mid}&awinaffid={awin_id}&ued={dest_enc}",
                    ref,
                )

    return ""  # Nessun affiliato configurato → si usa _link_diretto_piattaforma


# ── Ripiego quando non c'e' affiliazione ───────────────────────────────────
# ⚠️ Prima si cadeva sul link JustWatch di TMDb: l'utente toccava "Netflix" e
# si ritrovava su themoviedb.org, in inglese, con un altro elenco di
# piattaforme. Una promessa non mantenuta proprio nel punto in cui la scheda
# deve rispondere a "dove lo vedo".
#
# RICERCA dove il formato e' noto e affidabile, HOME altrove. Meglio la home
# della piattaforma giusta che una ricerca su un URL inventato che finisce in
# pagina di errore o di login.
_RICERCA_PIATTAFORMA = {
    # Tutti e tre verificati a mano aprendo l'URL senza essere autenticati:
    # la pagina di ricerca risponde e mostra risultati.
    "Netflix":    "https://www.netflix.com/search?q={q}",
    "Paramount+": "https://www.paramountplus.com/it/search/?query={q}",
    "Apple TV+":  "https://tv.apple.com/it/search?term={q}",
    # Il negozio Apple vive sullo stesso dominio e la stessa ricerca lo copre.
    # ⚠️ Senza questa riga la correzione del nome avrebbe spedito le righe di
    # noleggio e acquisto su JustWatch.
    "Apple TV":   "https://tv.apple.com/it/search?term={q}",
    # ⚠️ Disney+ NON va qui: /it-it/search?q= risponde "pagina non trovata".
    # Resta sulla home, dove almeno l'utente atterra sulla piattaforma giusta.
}

_HOME_PIATTAFORMA = {
    # Netflix c'e' anche qui, non solo nella ricerca: se il titolo mancasse,
    # senza questa voce si ricadrebbe su JustWatch invece che su Netflix.
    "Netflix":     "https://www.netflix.com/it/",
    "Disney+":     "https://www.disneyplus.com/it-it",
    "Paramount+":  "https://www.paramountplus.com/it/",
    "Apple TV+":   "https://tv.apple.com/it",
    "Apple TV":    "https://tv.apple.com/it",
    "NOW":         "https://www.nowtv.it/",
    "Rakuten TV":  "https://rakuten.tv/it",
    "Chili":       "https://it.chili.com/",
    "TIMVISION":   "https://www.timvision.it/",
    # ⚠️ Solo la home, NON una ricerca: il catalogo DAZN e' fatto di eventi
    # con una data, non di titoli, e un URL di ricerca inventato finirebbe in
    # pagina di errore. Vale la regola scritta sopra questa tabella.
    "DAZN":        "https://www.dazn.com/it-IT/",
    "Canal+":      "https://www.canalplus.com/",
    "Amazon Video": "https://www.primevideo.com/",
    "Prime Video": "https://www.primevideo.com/",
}


def _link_diretto_piattaforma(provider_name: str, title: str = "") -> str:
    """
    Link alla piattaforma quando non c'e' un link affiliato.

    Restituisce stringa vuota se la piattaforma non e' in tabella: in quel
    caso il chiamante ricade su JustWatch, che resta meglio di niente.
    """
    import urllib.parse

    nome = (provider_name or "").strip()
    if not nome:
        return ""

    modello = _RICERCA_PIATTAFORMA.get(nome)
    if modello and title:
        return modello.format(q=urllib.parse.quote_plus(title))

    return _HOME_PIATTAFORMA.get(nome, "")


PROVIDER_META = {
    8:    {"name": "Netflix",        "color": "#E50914"},
    9:    {"name": "Prime Video",    "color": "#00A8E0"},
    10:   {"name": "Amazon Video",   "color": "#00A8E0"},
    35:   {"name": "Rakuten TV",     "color": "#BF0000"},
    39:   {"name": "NOW",            "color": "#00BCD4"},
    40:   {"name": "Chili",          "color": "#FF6600"},
    119:  {"name": "Prime Video",    "color": "#00A8E0"},
    149:  {"name": "Rakuten TV",     "color": "#BF0000"},
    235:  {"name": "TIMVISION",      "color": "#E60000"},
    337:  {"name": "Disney+",        "color": "#113CCF"},
    341:  {"name": "Apple TV+",      "color": "#555555"},
    350:  {"name": "Apple TV+",      "color": "#555555"},
    381:  {"name": "Canal+",         "color": "#000000"},
    531:  {"name": "Paramount+",     "color": "#0064FF"},
    619:  {"name": "Disney+",        "color": "#113CCF"},
    1796: {"name": "Prime Video",    "color": "#00A8E0"},  # Amazon Prime Video with Ads
}


# ⚠️ I provider "canale" di TMDb portano nel nome DUE marchi: il servizio vero
# e il negozio che lo rivende. "Apple TV Plus Amazon Channel" e' Apple TV+
# venduto dentro Amazon, non Prime Video.
#
# Il riconoscimento per sottostringa qui sotto incontrava "amazon" per primo e
# lo chiamava "Prime Video": nella scheda compariva una riga "Prime Video" con
# il logo di Apple, e due righe per lo stesso abbonamento. Non era un caso
# isolato — OGNI "X Amazon Channel" (Paramount+, Starz, Crunchyroll, Discovery+)
# finiva chiamato Prime Video.
#
# Si toglie il suffisso del negozio PRIMA di cercare il marchio, cosi' resta il
# nome del servizio vero. L'elenco e' chiuso di proposito: un generico "channel"
# rovinerebbe i nomi che lo contengono per davvero (Hallmark Channel).
_SUFFISSI_CANALE = (
    "amazon channel",
    "apple tv channel",
    "roku premium channel",
)


def _togli_suffisso_canale(nome: str) -> str:
    """"Apple TV Plus Amazon Channel" -> "Apple TV Plus". Invariato se non e' un canale."""
    n = (nome or "").strip()
    basso = n.lower()
    for suff in _SUFFISSI_CANALE:
        if basso.endswith(suff):
            return n[: len(n) - len(suff)].strip(" -\u2013\u2014")
    return n


def _normalize_provider_name(raw_name: str, pid: int = None) -> tuple[str, str]:
    """
    Restituisce (nome_canonico, colore) per un provider TMDb.

    Strategia robusta:
    1. Se il provider_id è in PROVIDER_META → usa quello (path veloce)
    2. Altrimenti, pattern matching sul nome per varianti note
       (es. "Amazon Prime Video with Ads" → "Prime Video")

    Questo evita che ogni nuova variante TMDb (es. "Apple TV+ con pubblicità",
    "Disney+ Standard with Ads") sfugga al raggruppamento.
    """
    # 1. Lookup esplicito (path veloce)
    if pid and pid in PROVIDER_META:
        meta = PROVIDER_META[pid]
        return (meta["name"], meta.get("color", "#444"))

    # 2. Pattern matching sul nome (case-insensitive)
    # ⚠️ Sul nome RIPULITO dal suffisso del negozio, non su quello grezzo:
    # vedi la nota sopra _SUFFISSI_CANALE.
    pulito = _togli_suffisso_canale(raw_name)
    name_lower = pulito.lower()

    # Amazon (tutte le varianti: with Ads, Prime, Channels, ...)
    if "amazon" in name_lower or "prime video" in name_lower:
        return ("Prime Video", "#00A8E0")

    # ⚠️ "Apple TV Plus" / "Apple TV+" e' l'ABBONAMENTO. "Apple TV" da solo
    # e' il NEGOZIO dove si noleggia e si compra (l'ex iTunes Store): TMDb li
    # elenca come due provider distinti, e il secondo compare sotto noleggio e
    # acquisto. Con un unico controllo su "apple tv" il negozio diventava
    # "Apple TV+", e la scheda scriveva **"Apple TV+ - noleggio"**: un prodotto
    # che non esiste, perche' l'abbonamento non si noleggia a titolo.
    # Visto dal vivo l'11/11 su /api/v1/detail/movie/299534.
    #
    # ⚠️ L'ordine conta: il piu' specifico per primo. Invertendoli, "Apple TV
    # Plus" verrebbe catturato dalla riga del negozio e si romperebbe l'altro
    # verso.
    if "apple tv plus" in name_lower or "apple tv+" in name_lower:
        return ("Apple TV+", "#555555")
    if "apple tv" in name_lower:
        return ("Apple TV", "#555555")

    # ⚠️ AGGIUNTA NON RICHIESTA, trovata guardando la stessa risposta.
    # TMDb scrive "Timvision" sulle righe di noleggio e acquisto, con un
    # provider_id diverso dal 235 che sta in PROVIDER_META: il confronto per id
    # falliva, il nome non era in nessuna regola, e la riga usciva col nome
    # grezzo e il colore di ripiego. Da li' nessuna tabella la riconosceva piu'
    # — ne' gli affiliati, ne' i link diretti — e il link finiva su
    # themoviedb.org, cioe' esattamente il ripiego JustWatch che le tabelle qui
    # sotto esistono per evitare.
    # ⚠️ E quando l'affiliazione TIMVision su Awin verra' attivata, quella riga
    # NON la userebbe comunque: `awin_programs` cerca "TIMVISION" esatto.
    if "timvision" in name_lower:
        return ("TIMVISION", "#E60000")

    # ⚠️ DAZN non sta in PROVIDER_META e il suo provider_id su TMDb non e'
    # verificato: senza questa regola la riga uscirebbe col nome grezzo e il
    # colore di ripiego, e da li' nessuna tabella a valle la riconoscerebbe —
    # ne' il link diretto ne' l'affiliazione. E' lo stesso difetto che aveva
    # TIMVISION, trovato il giorno prima dell'approvazione.
    #
    # Il colore e' il giallo del marchio: se non corrisponde al brand kit e'
    # solo cosmetica, si cambia qui e basta.
    if "dazn" in name_lower:
        return ("DAZN", "#F8FF13")

    # Disney
    if "disney" in name_lower:
        return ("Disney+", "#113CCF")

    # Netflix (sometimes "Netflix Standard with Ads")
    if "netflix" in name_lower:
        return ("Netflix", "#E50914")

    # Paramount
    if "paramount" in name_lower:
        return ("Paramount+", "#0064FF")

    # Default: il nome TMDb senza il suffisso del negozio. Un canale di un
    # servizio che non sta nelle regole qui sopra esce col suo nome vero
    # ("Starz Amazon Channel" -> "Starz") invece che con quello di Amazon.
    return (pulito or raw_name or "", "#444")
# ──────────────────────────────────────────────────────────────────────────


def get_watch_providers(title: str, content_type: str = "movie", country: str = "IT") -> dict:
    """
    Recupera le piattaforme streaming per un film o serie TV.
    Restituisce dict con: flatrate, rent, buy, link.
    """
    if not TMDB_API_KEY or not title:
        return {}

    try:
        # 1. Cerca il titolo su TMDb
        if content_type == "tv":
            search_url = "https://api.themoviedb.org/3/search/tv"
        else:
            search_url = "https://api.themoviedb.org/3/search/movie"

        search_resp = requests.get(search_url, params={
            "api_key": TMDB_API_KEY,
            "query": title,
            "language": "it-IT",
        }, timeout=5)
        results = search_resp.json().get("results", [])

        if not results:
            return {}

        tmdb_id = results[0]["id"]

        # 2. Recupera watch providers
        if content_type == "tv":
            providers_url = f"https://api.themoviedb.org/3/tv/{tmdb_id}/watch/providers"
        else:
            providers_url = f"https://api.themoviedb.org/3/movie/{tmdb_id}/watch/providers"

        prov_resp = requests.get(providers_url, params={
            "api_key": TMDB_API_KEY,
        }, timeout=5)
        country_data = prov_resp.json().get("results", {}).get(country, {})

        if not country_data:
            return {}

        justwatch_link = country_data.get("link", "")

        def parse_providers(items):
            out = []
            seen = set()
            for p in (items or []):
                pid       = p.get("provider_id")
                logo_path = p.get("logo_path", "")
                raw_name  = p.get("provider_name", "")
                prov_name, prov_color = _normalize_provider_name(raw_name, pid)
                # Dedup sul nome FINALE: così "Amazon Prime Video with Ads" e
                # "Amazon Prime Video" entrambi mappati a "Prime Video" non si duplicano
                if prov_name in seen:
                    continue
                seen.add(prov_name)
                aff_link  = _build_affiliate_link(prov_name, title=title)
                out.append({
                    "name":         prov_name,
                    "logo_url":     f"https://image.tmdb.org/t/p/w45{logo_path}" if logo_path else "",
                    "color":        prov_color,
                    # Stesso ordine delle schede: affiliato → link diretto
                    # alla piattaforma → JustWatch.
                    "link":         aff_link or _link_diretto_piattaforma(prov_name, title) or justwatch_link,
                    "is_affiliate": bool(aff_link),
                })
            return out

        return {
            "flatrate": parse_providers(country_data.get("flatrate", [])),
            "rent":     parse_providers(country_data.get("rent", [])),
            "buy":      parse_providers(country_data.get("buy", [])),
            "link":     justwatch_link,
        }

    except Exception:
        return {}


# ─── Home platform strip ──────────────────────────────────────────────────
# Lista hardcoded dei provider_id TMDb per le piattaforme principali italiane.
# Sono ID stabili (cambiano molto raramente), ma se TMDb dovesse rinominare
# qualcosa la chiamata fallback e mostriamo solo quelli che TMDb ci ritorna.
HOME_PLATFORM_IDS = [
    8,    # Netflix
    119,  # Amazon Prime Video
    337,  # Disney+
    39,   # NOW
    350,  # Apple TV+
    531,  # Paramount+
    261,  # RaiPlay
    484,  # Mediaset Infinity
    29,   # Sky Go
    283,  # Crunchyroll
]

def get_home_platforms() -> list[dict]:
    """
    Ritorna i 10 provider streaming principali con loghi TMDb.
    Cache 30 giorni (loghi cambiano raramente).

    Output: [{provider_id, name, logo_url}, ...]
    Ordine: HOME_PLATFORM_IDS (manualmente curato per rilevanza IT).
    Se TMDb non risponde o non ha un provider, viene saltato.
    """
    cache_key = "home:platforms:v2:IT:movie"
    try:
        from core.tmdb_cache import cache_get, cache_set
        cached = cache_get(cache_key)
        if cached is not None:
            return cached
    except Exception:
        cache_get = None
        cache_set = None

    if not TMDB_API_KEY:
        return []

    # Recupera lista completa provider movie + tv per la regione IT.
    # Movie copre la maggior parte; TV usato come merge per provider mancanti.
    by_id = {}

    for endpoint in ("movie", "tv"):
        try:
            r = requests.get(
                f"https://api.themoviedb.org/3/watch/providers/{endpoint}",
                params={
                    "api_key": TMDB_API_KEY,
                    "language": "it-IT",
                    "watch_region": "IT",
                },
                timeout=5,
            )
            for p in (r.json().get("results") or []):
                pid = p.get("provider_id")
                if pid in HOME_PLATFORM_IDS and pid not in by_id:
                    by_id[pid] = {
                        "provider_id": pid,
                        "slug":        PLATFORM_ID_TO_SLUG.get(pid, ""),
                        "name":        p.get("provider_name") or "",
                        "logo_url":    f"https://image.tmdb.org/t/p/original{p.get('logo_path','')}"
                                       if p.get("logo_path") else "",
                    }
        except Exception:
            continue

    # Ordina secondo HOME_PLATFORM_IDS (manualmente curato), salta mancanti
    ordered = [by_id[pid] for pid in HOME_PLATFORM_IDS if pid in by_id and by_id[pid]["logo_url"]]

    if cache_set and ordered:
        try:
            cache_set(cache_key, ordered, ttl=30 * 24 * 60 * 60)  # 30gg
        except Exception:
            pass

    return ordered


# ═════════════════════════════════════════════════════════════════════════
# PAGINA FILTRO PIATTAFORMA — /piattaforma/{slug}
# ═════════════════════════════════════════════════════════════════════════

# Mappa slug URL → (provider_id TMDb, nome display, URL ufficiale per CTA)
# Slug volutamente in italiano, semplice, SEO-friendly. Sono URL stabili.
PLATFORM_SLUGS = {
    "netflix":            (8,   "Netflix",            "https://www.netflix.com/it/"),
    "prime-video":        (119, "Prime Video",        "https://www.primevideo.com/"),
    "disney-plus":        (337, "Disney+",            "https://www.disneyplus.com/it-it"),
    "now":                (39,  "NOW",                "https://www.nowtv.it/"),
    "apple-tv-plus":      (350, "Apple TV+",          "https://tv.apple.com/it"),
    "paramount-plus":     (531, "Paramount+",         "https://www.paramountplus.com/it/"),
    "raiplay":            (261, "RaiPlay",            "https://www.raiplay.it/"),
    "mediaset-infinity":  (484, "Mediaset Infinity",  "https://mediasetinfinity.mediaset.it/"),
    "sky-go":             (29,  "Sky Go",             "https://www.sky.it/sky-go"),
    "crunchyroll":        (283, "Crunchyroll",        "https://www.crunchyroll.com/it/"),
}

# Mappa inversa per URL building dalla home (provider_id → slug)
PLATFORM_ID_TO_SLUG = {pid: slug for slug, (pid, _, _) in PLATFORM_SLUGS.items()}


def get_platform_subscribe_link(slug: str) -> str:
    """
    Costruisce il CTA "Abbonati a X" per la pagina piattaforma.
    Usa _build_affiliate_link se programma attivo, altrimenti link ufficiale.
    """
    if slug not in PLATFORM_SLUGS:
        return ""
    pid, name, fallback_url = PLATFORM_SLUGS[slug]

    # Amazon: la CTA "Abbonati" deve puntare alla landing della prova gratuita
    # Prime, non a una ricerca vuota nel catalogo instant-video.
    # amazon.it/provaprime è l'UNICA pagina che genera il bounty (3 € per
    # prova attivata): iscrizioni da altre pagine non vengono conteggiate.
    _amz = os.environ.get("AFFILIATE_AMAZON", "")
    if _amz:
        _n = (name or "").lower()
        if ("amazon" in _n) or ("prime video" in _n):
            # ⚠️ `slug` e non il nome: nel report di Amazon si deve poter
            # distinguere /piattaforma/prime-video da /piattaforma/netflix,
            # anche se il link e' lo stesso.
            return _con_ascsubtag(
                f"https://www.amazon.it/provaprime?tag={_amz}",
                _amazon_ascsubtag("provaprime", title=slug),
            )

    # Prova affiliate (vuota se non configurato)
    aff = _build_affiliate_link(name, title="", tmdb_id=None)
    if aff:
        return aff

    # Fallback: link ufficiale alla piattaforma
    return fallback_url



def get_amazon_bounty_link(posto: str = "bounty") -> str:
    """
    Link alla prova gratuita Prime (bounty 3 €).
    Stringa vuota se il tag affiliato non è configurato.

    `posto` finisce nell'ascsubtag e dice da quale punto del sito e' partito
    il clic. Ha un valore di ripiego, cosi' i chiamanti esistenti non cambiano:
    chi vuole distinguere il proprio punto lo passa.
    """
    tag = os.environ.get("AFFILIATE_AMAZON", "")
    if not tag:
        return ""
    return _con_ascsubtag(
        f"https://www.amazon.it/provaprime?tag={tag}",
        _amazon_ascsubtag(posto or "bounty"),
    )


def get_platform_content(slug: str, content_type: str = "movie", limit: int = 60) -> tuple:
    """
    Top film/serie più popolari su una piattaforma streaming.
    Cache 6h.

    Returns: (items, is_fallback)
        items: lista di dict (tmdb_id, title, poster_url, rating, year, content_type)
        is_fallback: True se TMDb aveva troppo pochi risultati per questa piattaforma
                     e abbiamo riempito con i top popolari generali (es. RaiPlay).

    Soglia fallback: <12 risultati = piattaforma "povera" su TMDb.
    """
    if slug not in PLATFORM_SLUGS or not TMDB_API_KEY:
        return [], False

    pid, _, _ = PLATFORM_SLUGS[slug]
    ct = "tv" if content_type == "tv" else "movie"

    cache_key = f"platform_content:v2:{slug}:{ct}:{limit}"
    try:
        from core.tmdb_cache import cache_get, cache_set
        cached = cache_get(cache_key)
        if cached is not None:
            # cached è [items, is_fallback]
            if isinstance(cached, list) and len(cached) == 2 and isinstance(cached[0], list):
                return cached[0], cached[1]
            # retrocompatibilità v1 cache: era una lista flat
            return cached, False
    except Exception:
        cache_get = None
        cache_set = None

    # 1. Tentativo standard: filtro per piattaforma
    results = _discover_tmdb(ct=ct, with_provider=pid, limit=limit)

    # 2. Se troppo pochi → fallback "popolari in Italia"
    is_fallback = False
    if len(results) < 12:
        is_fallback = True
        seen_ids = {r["tmdb_id"] for r in results}
        extra = _discover_tmdb(ct=ct, with_provider=None, limit=limit + 5)
        for r in extra:
            if r["tmdb_id"] not in seen_ids:
                results.append(r)
                seen_ids.add(r["tmdb_id"])
                if len(results) >= limit:
                    break

    if cache_set and results:
        try:
            cache_set(cache_key, [results, is_fallback], ttl=6 * 60 * 60)
        except Exception:
            pass

    return results, is_fallback


def _discover_tmdb(ct: str, with_provider: int = None, limit: int = 60) -> list:
    """Helper: chiama TMDb /discover su 3 pagine, restituisce lista normalizzata."""
    out = []
    seen_ids = set()

    for page in range(1, 4):
        if len(out) >= limit:
            break
        try:
            params = {
                "api_key": TMDB_API_KEY,
                "language": "it-IT",
                "watch_region": "IT",
                "sort_by": "popularity.desc",
                "page": page,
                "vote_count.gte": 5,
                "include_adult": "false",  # Filtra contenuti per adulti lato TMDb
            }
            if with_provider:
                params["with_watch_providers"] = with_provider
            r = requests.get(
                f"https://api.themoviedb.org/3/discover/{ct}",
                params=params,
                timeout=6,
            )
            for item in r.json().get("results", []):
                # Doppio filtro post-fetch (difensivo: include_adult può lasciar passare
                # alcuni titoli adult-adjacent come documentari sul porno)
                if _is_adult_content(item):
                    continue
                tid = item.get("id")
                if not tid or tid in seen_ids:
                    continue
                seen_ids.add(tid)
                poster = item.get("poster_path")
                if not poster:
                    continue

                if ct == "movie":
                    title = pick_readable_title(item, "movie")
                    date  = item.get("release_date", "")
                else:
                    title = pick_readable_title(item, "tv")
                    date  = item.get("first_air_date", "")
                if not title:
                    continue

                out.append({
                    "tmdb_id":      tid,
                    "title":        title,
                    "poster_url":   f"https://image.tmdb.org/t/p/w342{poster}",
                    "rating":       round(float(item.get("vote_average") or 0), 1),
                    "year":         date[:4] if date else "",
                    "content_type": ct,
                })
                if len(out) >= limit:
                    break
        except Exception:
            continue

    return out


def get_platform_meta(slug: str) -> dict:
    """
    Metadata per l'header pagina piattaforma:
    nome display, logo TMDb (recuperato da get_home_platforms cache), CTA abbonamento.
    """
    if slug not in PLATFORM_SLUGS:
        return {}
    pid, name, _ = PLATFORM_SLUGS[slug]

    # Riusa la cache di get_home_platforms per il logo
    logo_url = ""
    try:
        platforms = get_home_platforms()
        for p in platforms:
            if p.get("provider_id") == pid:
                logo_url = p.get("logo_url", "")
                break
    except Exception:
        pass

    return {
        "slug":            slug,
        "provider_id":     pid,
        "name":            name,
        "logo_url":        logo_url,
        "subscribe_link":  get_platform_subscribe_link(slug),
    }


# ═════════════════════════════════════════════════════════════════════════
# PAGINE SEO "/migliori-{tipo}-{genere}-su-{piattaforma}"
# ═════════════════════════════════════════════════════════════════════════

# Selezione pilot: 6 generi × 2 tipi × 5 piattaforme = 60 pagine.
# Limitato alle piattaforme con catalogo TMDb completo (le big 5).
BEST_PILOT_GENRES = ["thriller", "comedy", "drammatici", "azione", "fantasy", "horror"]

# Mappa genere "pilot" → (genre_id_movie, genre_id_tv, label_singolare, label_plurale)
# Label per i titoli SEO ("migliori film thriller", "migliori serie TV comedy")
BEST_GENRE_META = {
    "thriller":    {"movie_id": 53,  "tv_id": 9648, "label": "thriller"},
    "comedy":      {"movie_id": 35,  "tv_id": 35,   "label": "commedia"},
    "drammatici":  {"movie_id": 18,  "tv_id": 18,   "label": "drammatici"},
    "azione":      {"movie_id": 28,  "tv_id": 10759,"label": "d'azione"},
    "fantasy":     {"movie_id": 14,  "tv_id": 10765,"label": "fantasy"},
    "horror":      {"movie_id": 27,  "tv_id": 9648, "label": "horror"},
}

BEST_PILOT_PLATFORMS = [
    "netflix", "prime-video", "disney-plus", "apple-tv-plus", "paramount-plus",
]


def parse_best_slug(slug: str) -> dict | None:
    """
    Decompone uno slug "/migliori-{slug}" nei suoi componenti.

    Esempi accettati:
        film-thriller-su-netflix       → {tipo:film, genere:thriller, platform:netflix}
        serie-tv-comedy-su-prime-video → {tipo:serie, genere:comedy, platform:prime-video}

    Restituisce None se il pattern non matcha (404).
    """
    if not slug or "-su-" not in slug:
        return None

    left, _, platform = slug.partition("-su-")
    if platform not in BEST_PILOT_PLATFORMS:
        return None

    # left è "{tipo}-{genere}". Tipo può essere "film" o "serie-tv".
    if left.startswith("serie-tv-"):
        tipo = "serie"
        genere = left[len("serie-tv-"):]
    elif left.startswith("film-"):
        tipo = "film"
        genere = left[len("film-"):]
    else:
        return None

    if genere not in BEST_PILOT_GENRES:
        return None

    return {"tipo": tipo, "genere": genere, "platform": platform}


def build_best_slug(tipo: str, genere: str, platform: str) -> str:
    """Inverso di parse_best_slug. Costruisce lo slug canonico."""
    type_part = "serie-tv" if tipo == "serie" else "film"
    return f"{type_part}-{genere}-su-{platform}"


def iter_all_best_combos():
    """
    Itera tutte le 60 combinazioni pilot.
    Yields: (slug, tipo, genere, platform) per ognuna.
    Usato dalla sitemap.
    """
    for tipo in ("film", "serie"):
        for genere in BEST_PILOT_GENRES:
            for platform in BEST_PILOT_PLATFORMS:
                slug = build_best_slug(tipo, genere, platform)
                yield slug, tipo, genere, platform


def get_best_content(tipo: str, genere: str, platform: str, limit: int = 30) -> list:
    """
    Top {limit} titoli per la combinazione tipo+genere+piattaforma.
    Cache 6h (popolarità fluttua poco).

    Usa _discover_tmdb come backbone (estensione di /piattaforma/).
    Ritorna lista di dict con: tmdb_id, title, poster_url, rating, year,
    content_type, overview (per le top 5 con descrizione).
    """
    if not TMDB_API_KEY:
        return []

    if platform not in PLATFORM_SLUGS or genere not in BEST_GENRE_META:
        return []

    pid, _, _ = PLATFORM_SLUGS[platform]
    ct = "tv" if tipo == "serie" else "movie"

    genre_id = BEST_GENRE_META[genere].get("tv_id" if ct == "tv" else "movie_id")
    if not genre_id:
        return []

    cache_key = f"best:v1:{tipo}:{genere}:{platform}:{limit}"
    try:
        from core.tmdb_cache import cache_get, cache_set
        cached = cache_get(cache_key)
        if cached is not None:
            return cached
    except Exception:
        cache_get = None
        cache_set = None

    # Chiamata TMDb con doppio filtro: provider + genre.
    # NB: with_genres su TMDb significa "ha quel genere TRA i suoi", non "genere
    # principale". Es. The Wolf of Wall Street e' Crime+Dramma+Commedia insieme →
    # rientrerebbe in "commedia" pur non essendolo. Sotto filtriamo sul genere
    # PRINCIPALE (genre_ids[0], che TMDb ordina per rilevanza) e riordiniamo con
    # un mix voto-pesato + popolarita', invece della sola popularity.desc.
    #
    # Pesi del punteggio finale: alza VOTO_W per premiare la qualita', POP_W per
    # premiare i titoli piu' cercati del momento.
    VOTO_W = 0.70
    POP_W  = 0.30
    BAYES_M = 500     # voti "di garanzia": sotto questa soglia il voto pesa meno

    raw = []
    seen_ids = set()
    # piu' pagine del necessario: il filtro sul genere principale scarta parecchio
    for page in range(1, 7):
        try:
            r = requests.get(
                f"https://api.themoviedb.org/3/discover/{ct}",
                params={
                    "api_key": TMDB_API_KEY,
                    "language": "it-IT",
                    "watch_region": "IT",
                    "with_watch_providers": pid,
                    "with_genres": genre_id,
                    "sort_by": "popularity.desc",
                    "page": page,
                    "vote_count.gte": 50,  # qualita' piu' stretta delle pagine piattaforma
                    "vote_average.gte": 6.0,  # solo "buoni"/"ottimi"
                },
                timeout=6,
            )
            results = r.json().get("results", [])
            if not results:
                break
            for item in results:
                # Filtro contenuti per adulti (difensivo)
                if _is_adult_content(item):
                    continue
                tid = item.get("id")
                if not tid or tid in seen_ids:
                    continue
                poster = item.get("poster_path")
                if not poster:
                    continue
                # ── FILTRO GENERE PRINCIPALE ──
                # Tiene solo i titoli il cui PRIMO genere e' quello della pagina.
                gids = item.get("genre_ids", []) or []
                if not gids or gids[0] != genre_id:
                    continue
                seen_ids.add(tid)

                if ct == "movie":
                    title = pick_readable_title(item, "movie")
                    date  = item.get("release_date", "")
                else:
                    title = pick_readable_title(item, "tv")
                    date  = item.get("first_air_date", "")
                if not title:
                    continue

                raw.append({
                    "tmdb_id":      tid,
                    "title":        title,
                    "poster_url":   f"https://image.tmdb.org/t/p/w342{poster}",
                    "rating":       round(float(item.get("vote_average") or 0), 1),
                    "year":         date[:4] if date else "",
                    "content_type": ct,
                    "overview":     (item.get("overview") or "").strip(),
                    "_vote":        float(item.get("vote_average") or 0),
                    "_votes":       int(item.get("vote_count") or 0),
                    "_pop":         float(item.get("popularity") or 0),
                })
        except Exception:
            continue

    # ── PUNTEGGIO: voto-pesato (bayesiano) + popolarita' normalizzata ──
    if raw:
        media_globale = sum(x["_vote"] for x in raw) / len(raw)
        pop_max = max((x["_pop"] for x in raw), default=1.0) or 1.0
        for x in raw:
            v, n = x["_vote"], x["_votes"]
            bayes = (n / (n + BAYES_M)) * v + (BAYES_M / (n + BAYES_M)) * media_globale
            voto_norm = bayes / 10.0
            pop_norm  = x["_pop"] / pop_max
            x["_score"] = VOTO_W * voto_norm + POP_W * pop_norm
        raw.sort(key=lambda x: x["_score"], reverse=True)

    out = []
    for x in raw[:limit]:
        for k in ("_vote", "_votes", "_pop", "_score"):
            x.pop(k, None)
        out.append(x)

    if cache_set and out:
        try:
            cache_set(cache_key, out, ttl=6 * 60 * 60)
        except Exception:
            pass

    return out


def get_best_meta(tipo: str, genere: str, platform: str) -> dict:
    """
    Metadata SEO + display per la pagina "I migliori {tipo} {genere} su {platform}".
    """
    if platform not in PLATFORM_SLUGS or genere not in BEST_GENRE_META:
        return {}

    _, platform_name, _ = PLATFORM_SLUGS[platform]
    genre_label = BEST_GENRE_META[genere]["label"]

    # "I migliori film thriller su Netflix" / "Le migliori serie TV thriller su Netflix"
    if tipo == "serie":
        h1   = f"Le migliori serie TV {genre_label} su {platform_name}"
        seo_title = f"Migliori serie TV {genre_label} su {platform_name} | CosaGuardo"
        seo_desc  = (
            f"Le migliori serie TV {genre_label} disponibili su {platform_name} oggi in Italia. "
            f"Classifica aggiornata in base alla popolarità e ai voti del pubblico."
        )
    else:
        h1   = f"I migliori film {genre_label} su {platform_name}"
        seo_title = f"Migliori film {genre_label} su {platform_name} | CosaGuardo"
        seo_desc  = (
            f"I migliori film {genre_label} disponibili su {platform_name} oggi in Italia. "
            f"Classifica aggiornata in base alla popolarità e ai voti del pubblico."
        )

    return {
        "h1":               h1,
        "seo_title":        seo_title,
        "seo_desc":         seo_desc,
        "tipo":             tipo,
        "genere":           genere,
        "genre_label":      genre_label,
        "platform":         platform,
        "platform_name":    platform_name,
        "platform_logo":    "",  # popolato dalla view
        "platform_subscribe_link": get_platform_subscribe_link(platform),
    }


# ═════════════════════════════════════════════════════════════════════════
# FILTRO CONTENUTI PER ADULTI
# ═════════════════════════════════════════════════════════════════════════
# Tutte le chiamate TMDb passano include_adult=false, ma per sicurezza
# usiamo un filtro post-fetch difensivo che cattura:
# - flag `adult` esplicito di TMDb
# - keyword fortemente associate a porn nel titolo (porn, xxx, ecc.)
# - production company di etichette adult (Brazzers, Wicked Pictures, ecc.)

# Keyword nel titolo. Volutamente CONSERVATIVE per evitare falsi positivi
# (es. "hardcore" matcherebbe "Hardcore Henry" che è mainstream).
# Ricerche con substring su title.lower() — tutte minuscole.
_ADULT_TITLE_KEYWORDS = {
    "porn", " xxx", "xxx ", "porno", "erotic", "erotica",
    "naughty america", "brazzers", "bangbros", "playboy", "hustler",
    "wicked pictures", "elegant angel", "adult time",
}

# Production companies di etichette adult.
_ADULT_PRODUCTION_KEYWORDS = {
    "vivid entertainment", "evil angel", "wicked pictures",
    "naughty america", "brazzers", "elegant angel", "hustler video",
    "adult video news", "girlsway", "bang bros",
}


def _is_adult_content(item: dict) -> bool:
    """
    Difensivo: True se l'item TMDb è un contenuto per adulti.
    Usato come filtro su tutti i risultati TMDb dopo include_adult=false.
    """
    if not isinstance(item, dict):
        return False

    # 1. Flag esplicito TMDb
    if item.get("adult") is True:
        return True

    # 2. Title/name keyword
    title = (item.get("title") or item.get("name") or
             item.get("original_title") or item.get("original_name") or "")
    title_l = title.lower()
    for kw in _ADULT_TITLE_KEYWORDS:
        if kw in title_l:
            return True

    # 3. Production companies (presente nei detail completi)
    for company in (item.get("production_companies") or []):
        cname = (company.get("name") or "").lower()
        for kw in _ADULT_PRODUCTION_KEYWORDS:
            if kw in cname:
                return True

    return False


def filter_adult_results(items: list) -> list:
    """Rimuove contenuti per adulti da una lista di item TMDb."""
    if not items:
        return items
    return [it for it in items if not _is_adult_content(it)]


# ─── Filtro leggibilità titoli (Strategia D, 06/2026) ───────────────────────
# TMDb a volte restituisce titoli nella lingua originale (devanagari per
# hindi/tamil/telugu, hangul per coreano, kanji/kana per giapponese, arabo,
# cirillico, tailandese, ecc.) quando manca la traduzione italiana. Per un
# utente italiano questi titoli sembrano "bug" perché illeggibili. Filtriamo
# tutti gli item dove né il titolo localizzato né l'original_title sono in
# alfabeto leggibile (latino + accenti europei). Pattern chirurgico: NON
# filtriamo per original_language (escluderebbe anche titoli stranieri con
# titolo italiano disponibile) ma per leggibilità reale del display title.

# Pattern: lettere latine (a-zA-Z) + cifre + spazi + punteggiatura comune
# + accenti latini estesi U+00C0-U+017F (italiano/francese/spagnolo/tedesco
# /portoghese) + dash/quote tipografici U+2013-U+201D.
_LATIN_READABLE_PATTERN = re.compile(
    r"^[A-Za-z0-9\s\-:.,'!?&()\[\]/+*\u00C0-\u017F\u2013\u2014\u2018\u2019\u201C\u201D]+$"
)


def _is_latin_readable(text: str) -> bool:
    """True se il testo è leggibile da un utente italiano (caratteri latini).
    Falso per stringhe vuote, None, o testi con caratteri non-latini."""
    if not text or not isinstance(text, str):
        return False
    return bool(_LATIN_READABLE_PATTERN.match(text.strip()))


def pick_readable_title(item: dict, content_type: str = "movie") -> "str | None":
    """
    Ritorna il miglior titolo leggibile da un item TMDb, o None se nessuno
    è leggibile (in quel caso l'item va escluso dal feed).

    Logica:
      1. Prova `title` / `name` (titolo localizzato it-IT)
      2. Se non latino, prova `original_title` / `original_name`
      3. Se neanche quello è latino → None (item da escludere)

    `content_type`: "movie" o "tv", determina quali campi TMDb usare.
    """
    if not isinstance(item, dict):
        return None
    is_tv = content_type == "tv"
    primary = item.get("name") if is_tv else item.get("title")
    if _is_latin_readable(primary):
        return primary
    original = item.get("original_name") if is_tv else item.get("original_title")
    if _is_latin_readable(original):
        return original
    return None


def filter_unreadable_titles(items: list, content_type: str = "movie") -> list:
    """Rimuove item TMDb con titoli non leggibili (es. devanagari, hangul, ecc.).
    Da usare quando un payload upstream non passa già per pick_readable_title."""
    if not items:
        return items
    return [it for it in items if pick_readable_title(it, content_type) is not None]


# ─── FILTRO QUALITA' FEED (Strategia E) ────────────────────────────────────
# I feed globali TMDb (tv/popular, trending) sono ordinati su un pubblico
# mondiale: TG tedeschi e telenovelas brasiliane risultano "popolari" perche'
# hanno migliaia di episodi e un pubblico locale enorme, ma per una guida
# streaming italiana sono rumore (schede incomplete, nessuno li cerca).

# Generi TV da escludere sempre dai feed editoriali.
#   10763 News    -> Tagesschau e ogni telegiornale
#   10766 Soap    -> Malhacao e le telenovelas quotidiane
#   10767 Talk    -> talk show locali
#   10764 Reality -> reality regionali
_FEED_EXCLUDED_TV_GENRES = {10763, 10766, 10767, 10764}

# Soglia minima di voti: sotto questa il titolo e' di fatto sconosciuto.
# Piu' bassa sui film perche' un'uscita al cinema ha pochi voti per definizione.
_FEED_MIN_VOTES_TV = 100
_FEED_MIN_VOTES_MOVIE = 50

# Valvola di sfogo per i casi singoli che sfuggono ai filtri automatici:
# aggiungere qui il tmdb_id e sparisce da tutti i feed.
_FEED_DENYLIST_TMDB_IDS = {
    "tv": set(),
    "movie": set(),
}


def is_low_value_feed_item(item: dict, content_type: str = "tv") -> bool:
    """
    True se l'item TMDb non merita di comparire in un feed editoriale.

    Da usare DOPO pick_readable_title e _is_adult_content, come ultimo
    setaccio prima di costruire la card. Non fa chiamate di rete: lavora
    solo sui campi gia' presenti nella risposta del feed.

    Scarta:
      1. id in denylist manuale
      2. generi esclusi (news/soap/talk/reality) -> solo serie TV
      3. overview it-IT vuota (= nessuno ha mai localizzato il titolo in
         italiano, segnale forte di irrilevanza per il mercato IT)
      4. vote_count sotto soglia
      5. poster e backdrop entrambi assenti
    """
    if not isinstance(item, dict):
        return True

    is_tv = content_type == "tv"

    # 1. Denylist manuale
    tmdb_id = item.get("id")
    if tmdb_id and tmdb_id in _FEED_DENYLIST_TMDB_IDS.get(content_type, set()):
        return True

    # 2. Generi esclusi (il campo esiste solo sui feed, non sui detail)
    if is_tv:
        for g in (item.get("genre_ids") or []):
            if g in _FEED_EXCLUDED_TV_GENRES:
                return True

    # 3. Overview italiana vuota
    if not (item.get("overview") or "").strip():
        return True

    # 4. Soglia voti
    min_votes = _FEED_MIN_VOTES_TV if is_tv else _FEED_MIN_VOTES_MOVIE
    try:
        if int(item.get("vote_count") or 0) < min_votes:
            return True
    except (TypeError, ValueError):
        return True

    # 5. Nessuna immagine utilizzabile
    if not (item.get("poster_path") or item.get("backdrop_path")):
        return True

    return False

