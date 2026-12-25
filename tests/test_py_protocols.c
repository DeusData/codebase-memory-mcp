/*
 * test_py_protocols.c — a Python class that satisfies a typing.Protocol without
 * naming it (pass_py_protocols.c): which pairs are linked, which are not, and
 * that an update leaves the graph a full index makes.
 */
#include "../src/foundation/compat.h"
#include "test_framework.h"
#include "test_helpers.h"
#include <foundation/compat_fs.h>
#include <pipeline/pipeline.h>
#include <pipeline/pipeline_internal.h>
#include <store/store.h>
#include <sqlite3.h>

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

enum { PYP_PADS = 52, PYP_TEXT = 1 << 16, PYP_PATH = 700 };

static const char PYP_PORTS[] =
    "from collections.abc import Sized\n"
    "from enum import StrEnum\n"
    "from typing import Any, ClassVar, Protocol, Self, TypeVar\n\n"
    "from library import LibraryProtocol\n\n"
    "T = TypeVar('T')\n\n\n"
    "class Basket:\n    total: int\n\n\n"
    "class GiftBasket(Basket):\n    pass\n\n\n"
    "class Store(Protocol):\n"
    "    async def load(self, key: str) -> Basket: ...\n\n"
    "    async def save(self, basket: Basket, *, force: bool = False) -> None: ...\n\n\n"
    "class Priced(Protocol):\n    amount: int\n\n\n"
    "class Titled(Protocol):\n    title: str\n\n    def describe(self) -> str: ...\n\n\n"
    "class Reader(Protocol[T]):\n    def read(self, source: T) -> T: ...\n\n\n"
    "class Rewinder(Reader[T], Protocol[T]):\n    def rewind(self) -> None: ...\n\n\n"
    "class Colour(StrEnum):\n    RED = 'red'\n\n\n"
    "class Size(StrEnum):\n    BIG = 'big'\n\n\n"
    "class Painted(Protocol):\n    paint: ClassVar[Colour]\n\n    def show(self) -> None: ...\n\n\n"
    "class Hooked(Protocol):\n    def hook(self, *args: Any, **kwargs: Any) -> None: ...\n\n\n"
    "class Ranked(Protocol):\n    def outranks(self, other: Self) -> bool: ...\n\n\n"
    "class Closing(Sized, Protocol):\n"
    "    def shut(self) -> None:\n        self.shut_at = 1\n\n\n"
    "class Foreign(LibraryProtocol, Protocol):\n    def shut(self) -> None: ...\n";

/* Each class satisfies the Protocol its name starts with. */
static const char PYP_FITS[] =
    "from cartlib import render_basket\n"
    "from pkg.ports import Basket, Colour, GiftBasket\n\n\n"
    "class StoreSql:\n"
    "    async def load(self, key: str) -> Basket: ...\n\n"
    "    async def save(self, basket: Basket, *, force: bool = False) -> None: ...\n\n\n"
    "class StoreCached(StoreSql):\n"
    "    async def load(self, key: str) -> GiftBasket: ...\n\n\n"
    "class StoreLoose:\n"
    "    async def load(self, key, attempts=3): ...\n\n"
    "    async def save(self, *args, **kwargs): ...\n\n\n"
    "class TitledCard:\n"
    "    def __init__(self) -> None:\n        self.title: str = 'card'\n\n"
    "    def describe(self) -> str: ...\n\n\n"
    "class TitledTag:\n"
    "    @property\n    def title(self) -> str: ...\n\n"
    "    def describe(self) -> str: ...\n\n\n"
    "class RewinderTape:\n"
    "    def read(self, source: bytes) -> bytes: ...\n\n"
    "    def rewind(self) -> None: ...\n\n\n"
    "class PricedItem:\n    amount: int\n\n\n"
    "class PaintedRed:\n    paint = Colour.RED\n\n    def show(self) -> None: ...\n\n\n"
    "class HookedOne:\n    def hook(self, first: int, second: str) -> None: ...\n\n\n"
    "class RankedBasket:\n"
    "    def outranks(self, other: 'RankedBasket') -> bool: ...\n\n\n"
    "class ClosingBox:\n"
    "    def __len__(self) -> int: ...\n\n"
    "    def shut(self) -> None: ...\n";

static const char PYP_CARTLIB[] = "#!/bin/sh\nrender_basket() {\n  echo basket\n}\n"
                                  "close_basket() {\n  echo closed\n}\n";

/* None satisfies a Protocol, each for one reason. */
static const char PYP_MISFITS[] =
    "from pkg.ports import Basket, Size, Store\n\n\n"
    "class NoSave:\n    async def load(self, key: str) -> Basket: ...\n\n\n"
    "class NotAsync:\n"
    "    def load(self, key: str) -> Basket: ...\n\n"
    "    def save(self, basket: Basket, *, force: bool = False) -> None: ...\n\n\n"
    "class OtherName:\n"
    "    async def load(self, ident: str) -> Basket: ...\n\n"
    "    async def save(self, basket: Basket, *, force: bool = False) -> None: ...\n\n\n"
    "class AsksMore:\n"
    "    async def load(self, key: str, region: str) -> Basket: ...\n\n"
    "    async def save(self, basket: Basket, *, force: bool = False) -> None: ...\n\n\n"
    "class NoForce:\n"
    "    async def load(self, key: str) -> Basket: ...\n\n"
    "    async def save(self, basket: Basket) -> None: ...\n\n\n"
    "class OtherResult:\n"
    "    async def load(self, key: str) -> int: ...\n\n"
    "    async def save(self, basket: Basket, *, force: bool = False) -> None: ...\n\n\n"
    "class OtherParameter:\n"
    "    async def load(self, key: int) -> Basket: ...\n\n"
    "    async def save(self, basket: Basket, *, force: bool = False) -> None: ...\n\n\n"
    "class NoTitle:\n    def describe(self) -> str: ...\n\n\n"
    "class OtherTitle:\n    title: int\n\n    def describe(self) -> str: ...\n\n\n"
    "class CallsTitle:\n"
    "    def title(self) -> str: ...\n\n"
    "    def describe(self) -> str: ...\n\n\n"
    "class WideTitle:\n    title: str | None\n\n    def describe(self) -> str: ...\n\n\n"
    "class OnlyArgs:\n"
    "    async def load(self, *args) -> Basket: ...\n\n"
    "    async def save(self, *args, **kwargs) -> None: ...\n\n\n"
    "class RanksNumbers:\n    def outranks(self, other: int) -> bool: ...\n\n\n"
    "class PaintedSize:\n    paint = Size.BIG\n\n    def show(self) -> None: ...\n\n\n"
    "class NoLength:\n    def shut(self) -> None: ...\n\n\n"
    /* Names the Protocol: its edges are the explicit ones. */
    "class Named(Store):\n"
    "    async def load(self, key: str) -> Basket: ...\n";

static const char PYP_USE[] = "from pkg.ports import Store\n\n\n"
                              "async def checkout(store: Store) -> None:\n"
                              "    await store.load('basket')\n";

/* "TYPE source>target" of every inferred edge, by name, in order. */
static const char PYP_WANT[] = "IMPLEMENTS ClosingBox>Closing\n"
                               "IMPLEMENTS HookedOne>Hooked\n"
                               "IMPLEMENTS PaintedRed>Painted\n"
                               "IMPLEMENTS RankedBasket>Ranked\n"
                               "IMPLEMENTS RewinderTape>Reader\n"
                               "IMPLEMENTS RewinderTape>Rewinder\n"
                               "IMPLEMENTS StoreCached>Store\n"
                               "IMPLEMENTS StoreLoose>Store\n"
                               "IMPLEMENTS StoreSql>Store\n"
                               "IMPLEMENTS TitledCard>Titled\n"
                               "IMPLEMENTS TitledTag>Titled\n"
                               "OVERRIDE ClosingBox.shut>Closing.shut\n"
                               "OVERRIDE HookedOne.hook>Hooked.hook\n"
                               "OVERRIDE PaintedRed.show>Painted.show\n"
                               "OVERRIDE RankedBasket.outranks>Ranked.outranks\n"
                               "OVERRIDE RewinderTape.read>Reader.read\n"
                               "OVERRIDE RewinderTape.rewind>Rewinder.rewind\n"
                               "OVERRIDE StoreCached.load>Store.load\n"
                               "OVERRIDE StoreLoose.load>Store.load\n"
                               "OVERRIDE StoreLoose.save>Store.save\n"
                               "OVERRIDE StoreSql.load>Store.load\n"
                               "OVERRIDE StoreSql.save>Store.save\n"
                               "OVERRIDE TitledCard.describe>Titled.describe\n"
                               "OVERRIDE TitledTag.describe>Titled.describe\n";

/* The project is in `root`/repo; its graphs stand beside it. */
static bool pyp_write(const char *root, const char *name, const char *content) {
    char path[PYP_PATH];
    snprintf(path, sizeof(path), "%s/repo/pkg", root);
    cbm_mkdir_p(path, 0755);
    snprintf(path, sizeof(path), "%s/repo/pkg/%s", root, name);
    return th_write_file(path, content) == 0;
}

static bool pyp_fixture(const char *root, int pads) {
    bool ok = pyp_write(root, "__init__.py", "") && pyp_write(root, "ports.py", PYP_PORTS) &&
              pyp_write(root, "fits.py", PYP_FITS) && pyp_write(root, "misfits.py", PYP_MISFITS) &&
              pyp_write(root, "use.py", PYP_USE) && pyp_write(root, "cartlib.sh", PYP_CARTLIB);
    for (int i = 0; ok && i < pads; i++) {
        char name[64];
        char body[128];
        snprintf(name, sizeof(name), "pad%d.py", i);
        snprintf(body, sizeof(body), "def pad%d():\n    return %d\n", i, i);
        ok = pyp_write(root, name, body);
    }
    return ok;
}

static cbm_store_t *pyp_index(const char *root, const char *db, bool parallel) {
    const char *old = getenv("CBM_WORKERS");
    char *saved = old ? strdup(old) : NULL;
    if (parallel) {
        cbm_setenv("CBM_WORKERS", "4", 1);
    }
    char repo[PYP_PATH];
    snprintf(repo, sizeof(repo), "%s/repo", root);
    cbm_pipeline_t *p = cbm_pipeline_new(repo, db, CBM_MODE_FULL);
    bool ok = p && cbm_pipeline_set_project_name(p, "pyp");
    if (ok) {
        cbm_pipeline_set_persistence(p, false);
        ok = cbm_pipeline_run(p) == 0;
    }
    cbm_pipeline_free(p);
    if (parallel) {
        if (saved) {
            cbm_setenv("CBM_WORKERS", saved, 1);
        } else {
            cbm_unsetenv("CBM_WORKERS");
        }
    }
    free(saved);
    return ok ? cbm_store_open_path(db) : NULL;
}

/* The rows of a one-column query, a line each. */
static const char *pyp_rows(cbm_store_t *store, const char *sql, char *out) {
    sqlite3_stmt *stmt = NULL;
    size_t used = 0;
    out[0] = '\0';
    if (sqlite3_prepare_v2(cbm_store_get_db(store), sql, -1, &stmt, NULL) != SQLITE_OK) {
        return "bad query";
    }
    while (sqlite3_step(stmt) == SQLITE_ROW && used < PYP_TEXT) {
        const char *row = (const char *)sqlite3_column_text(stmt, 0);
        used += (size_t)snprintf(out + used, PYP_TEXT - used, "%s\n", row ? row : "?");
    }
    sqlite3_finalize(stmt);
    return out;
}

/* Every IMPLEMENTS and OVERRIDE edge with the properties `props`. */
static const char *pyp_edges(cbm_store_t *store, const char *props, char *out) {
    char sql[2048];
    snprintf(sql, sizeof(sql),
             "SELECT e.type || ' ' || "
             "replace(replace(replace(s.qualified_name, 'pyp.pkg.ports.', ''),"
             " 'pyp.pkg.fits.', ''), 'pyp.pkg.misfits.', '') || '>' || "
             "replace(t.qualified_name, 'pyp.pkg.ports.', '')"
             " FROM edges e JOIN nodes s ON s.id = e.source_id JOIN nodes t ON t.id = e.target_id"
             " WHERE e.type IN ('IMPLEMENTS', 'OVERRIDE') AND e.properties = '%s' ORDER BY 1",
             props);
    return pyp_rows(store, sql, out);
}

#define PYP_EDGES_WHERE(types)                                                                   \
    "SELECT e.type || ' ' || s.qualified_name || '>' || t.qualified_name || ' ' || e.properties" \
    " FROM edges e JOIN nodes s ON s.id = e.source_id JOIN nodes t ON t.id = e.target_id"        \
    " WHERE e.type " types " ORDER BY 1"
#define PYP_ALL_EDGES PYP_EDGES_WHERE("NOT IN ('SIMILAR_TO', 'SEMANTICALLY_RELATED')")
#define PYP_TYPE_EDGES PYP_EDGES_WHERE("IN ('IMPLEMENTS', 'OVERRIDE', 'INHERITS')")

static int pyp_link_case(bool parallel) {
    static char got[PYP_TEXT];
    char *root = th_mktempdir("cbm-pyp");
    ASSERT_NOT_NULL(root);
    char db[PYP_PATH];
    snprintf(db, sizeof(db), "%s/graph.db", root);
    ASSERT_TRUE(pyp_fixture(root, parallel ? PYP_PADS : 0));
    cbm_store_t *store = pyp_index(root, db, parallel);
    ASSERT_NOT_NULL(store);
    ASSERT_STR_EQ(pyp_edges(store, CBM_PY_PROTOCOL_EDGE_PROPS, got), PYP_WANT);
    /* The class that names the Protocol keeps its explicit edge. */
    ASSERT_STR_EQ(pyp_edges(store, "{}", got),
                  "OVERRIDE Named.load>Store.load\n"
                  "OVERRIDE StoreCached.load>pyp.pkg.fits.StoreSql.load\n");
    /* The call stays where the source puts it. */
    ASSERT_STR_EQ(pyp_rows(store,
                           "SELECT t.qualified_name FROM edges e"
                           " JOIN nodes s ON s.id = e.source_id JOIN nodes t ON t.id = e.target_id"
                           " WHERE e.type = 'CALLS' AND s.name = 'checkout'",
                           got),
                  "pyp.pkg.ports.Store.load\n");
    cbm_store_close(store);
    th_rmtree(root);
    PASS();
}

TEST(py_protocols_link_the_classes_that_fit) {
    return pyp_link_case(false);
}

TEST(py_protocols_link_the_classes_that_fit_parallel) {
    return pyp_link_case(true);
}

/* The steps an update runs on the store make the edges a full index makes. */
TEST(py_protocols_store_twin_equals_full) {
    static char full[PYP_TEXT];
    static char got[PYP_TEXT];
    char *root = th_mktempdir("cbm-pyp");
    ASSERT_NOT_NULL(root);
    char db[PYP_PATH];
    snprintf(db, sizeof(db), "%s/graph.db", root);
    ASSERT_TRUE(pyp_fixture(root, 0));
    cbm_store_t *store = pyp_index(root, db, false);
    ASSERT_NOT_NULL(store);
    pyp_rows(store, PYP_ALL_EDGES, full);
    ASSERT_EQ(cbm_delta_unlink_py_protocols(store, "pyp"), 0);
    ASSERT_STR_EQ(pyp_edges(store, CBM_PY_PROTOCOL_EDGE_PROPS, got), "");
    ASSERT_EQ(cbm_delta_link_py_protocols(store, "pyp"), 0);
    ASSERT_STR_EQ(pyp_rows(store, PYP_ALL_EDGES, got), full);
    cbm_store_close(store);
    th_rmtree(root);
    PASS();
}

/* One edit, an update, and a full index of the same
 * tree. `partial` picks the update that works on the whole graph in memory,
 * else it is the repair on the store. */
static bool pyp_update_equals_full(const char *name, const char *content, bool partial,
                                   const char *gone, const char *made) {
    static char inc[PYP_TEXT];
    static char full[PYP_TEXT];
    /* The update in memory only runs in tests and loses edges of other kinds. */
    const char *edges = partial ? PYP_TYPE_EDGES : PYP_ALL_EDGES;
    char *root = th_mktempdir("cbm-pyp");
    char inc_db[PYP_PATH];
    char full_db[PYP_PATH];
    snprintf(inc_db, sizeof(inc_db), "%s/inc.db", root);
    snprintf(full_db, sizeof(full_db), "%s/full.db", root);
    bool ok = pyp_fixture(root, PYP_PADS);
    cbm_store_t *store = ok ? pyp_index(root, inc_db, false) : NULL;
    ok = store && (!gone || strstr(pyp_rows(store, PYP_ALL_EDGES, inc), gone));
    cbm_store_close(store);
    ok = ok && pyp_write(root, name, content);
    if (partial) {
        cbm_pipeline_incremental_test_force_legacy_partial_once();
    }
    store = ok ? pyp_index(root, inc_db, false) : NULL;
    cbm_incremental_route_t route = cbm_pipeline_incremental_test_last_route();
    cbm_incremental_route_t want =
        partial ? CBM_INCREMENTAL_ROUTE_LEGACY_PARTIAL : CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR;
    ok = store && route == want && pyp_rows(store, edges, inc);
    cbm_store_close(store);
    store = pyp_index(root, full_db, false);
    ok = store && pyp_rows(store, edges, full) && ok;
    cbm_store_close(store);
    ok = ok && strcmp(inc, full) == 0 && (!gone || !strstr(full, gone)) && strstr(full, made);
    if (!ok) {
        fprintf(stderr, "  [py-protocols %s] route %d, want %d\nupdated:\n%s\nfull:\n%s\n", name,
                (int)route, (int)want, inc, full);
    }
    th_rmtree(root);
    return ok;
}

/* A Python edit rebuilds in full; the repair parses a Python file only because it
 * reaches into an edited file of another language. fits.py imports from cartlib,
 * so an edit of cartlib.sh takes its classes out of the graph and puts them back.
 * The Protocol's file is not read. */
TEST(py_protocols_repair_equals_full) {
    ASSERT_TRUE(pyp_update_equals_full(
        "cartlib.sh", "#!/bin/sh\nrender_basket() {\n  echo basket\n}\n", false, "close_basket",
        "IMPLEMENTS pyp.pkg.fits.StoreSql>pyp.pkg.ports.Store "));
    PASS();
}

/* The class changes, the Protocol's file is not parsed again. */
TEST(py_protocols_update_of_a_class_equals_full) {
    ASSERT_TRUE(pyp_update_equals_full(
        "fits.py",
        "from pkg.ports import Basket\n\n\n"
        "class StoreSql:\n"
        "    async def load(self, key: str, region: str) -> Basket: ...\n\n"
        "    async def save(self, basket: Basket, *, force: bool = False) -> None: ...\n\n\n"
        "class StoreNew:\n"
        "    async def load(self, key: str) -> Basket: ...\n\n"
        "    async def save(self, basket: Basket, *, force: bool = False) -> None: ...\n",
        true, "IMPLEMENTS pyp.pkg.fits.StoreSql>pyp.pkg.ports.Store ",
        "IMPLEMENTS pyp.pkg.fits.StoreNew>pyp.pkg.ports.Store "));
    PASS();
}

/* The Protocol changes: classes of files that are not parsed again start and
 * stop to satisfy it. */
TEST(py_protocols_update_of_a_protocol_equals_full) {
    ASSERT_TRUE(pyp_update_equals_full(
        "ports.py",
        "from typing import Protocol\n\n\n"
        "class Basket:\n    total: int\n\n\n"
        "class GiftBasket(Basket):\n    pass\n\n\n"
        "class Store(Protocol):\n"
        "    def load(self, key: str) -> Basket: ...\n\n"
        "    def save(self, basket: Basket, *, force: bool = False) -> None: ...\n",
        true, "IMPLEMENTS pyp.pkg.fits.StoreSql>pyp.pkg.ports.Store ",
        "IMPLEMENTS pyp.pkg.misfits.NotAsync>pyp.pkg.ports.Store "));
    PASS();
}

SUITE(py_protocols) {
    RUN_TEST(py_protocols_link_the_classes_that_fit);
    RUN_TEST(py_protocols_link_the_classes_that_fit_parallel);
    RUN_TEST(py_protocols_store_twin_equals_full);
    RUN_TEST(py_protocols_repair_equals_full);
    RUN_TEST(py_protocols_update_of_a_class_equals_full);
    RUN_TEST(py_protocols_update_of_a_protocol_equals_full);
}
