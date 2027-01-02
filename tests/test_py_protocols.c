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

#include <stdatomic.h>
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

/* Files enough for the parallel route. */
static bool pyp_pads(const char *root, int pads) {
    bool ok = true;
    for (int i = 0; ok && i < pads; i++) {
        char name[64];
        char body[128];
        snprintf(name, sizeof(name), "pad%d.py", i);
        snprintf(body, sizeof(body), "def pad%d():\n    return %d\n", i, i);
        ok = pyp_write(root, name, body);
    }
    return ok;
}

static bool pyp_fixture(const char *root, int pads) {
    bool ok = pyp_write(root, "__init__.py", "") && pyp_write(root, "ports.py", PYP_PORTS) &&
              pyp_write(root, "fits.py", PYP_FITS) && pyp_write(root, "misfits.py", PYP_MISFITS) &&
              pyp_write(root, "use.py", PYP_USE) && pyp_write(root, "cartlib.sh", PYP_CARTLIB);
    return ok && pyp_pads(root, pads);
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

/* One edit, an update, and a full index of the same tree. `before`: what the file
 * holds at first, NULL when the fixture has it. `partial` picks the update that works on the whole
 * graph in memory, else it is the repair on the store. */
static bool pyp_update_equals_full(const char *name, const char *before, const char *content,
                                   bool partial, const char *gone, const char *made) {
    static char inc[PYP_TEXT];
    static char full[PYP_TEXT];
    /* The update in memory only runs in tests and loses edges of other kinds. */
    const char *edges = partial ? PYP_TYPE_EDGES : PYP_ALL_EDGES;
    char *root = th_mktempdir("cbm-pyp");
    char inc_db[PYP_PATH];
    char full_db[PYP_PATH];
    snprintf(inc_db, sizeof(inc_db), "%s/inc.db", root);
    snprintf(full_db, sizeof(full_db), "%s/full.db", root);
    bool ok = pyp_fixture(root, PYP_PADS) && (!before || pyp_write(root, name, before));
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

/* The repair parses a Python file because it reaches into an edited file of
 * another language. fits.py imports from cartlib,
 * so an edit of cartlib.sh takes its classes out of the graph and puts them back.
 * The Protocol's file is not read. */
TEST(py_protocols_repair_equals_full) {
    ASSERT_TRUE(pyp_update_equals_full(
        "cartlib.sh", NULL, "#!/bin/sh\nrender_basket() {\n  echo basket\n}\n", false,
        "close_basket", "IMPLEMENTS pyp.pkg.fits.StoreSql>pyp.pkg.ports.Store "));
    PASS();
}

/* The class changes, the Protocol's file is not parsed again. */
TEST(py_protocols_update_of_a_class_equals_full) {
    ASSERT_TRUE(pyp_update_equals_full(
        "fits.py", NULL,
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
        "ports.py", NULL,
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

/* ── One question each: a few files and the inferred edges they give ── */

typedef struct {
    const char *name;
    const char *text;
} pyp_file_t;

/* Every inferred edge of a project of these files, as "TYPE source>target". */
static const char *pyp_edges_of(const pyp_file_t *files, size_t count, bool parallel, char *out) {
    char *root = th_mktempdir("cbm-pyp");
    char db[PYP_PATH];
    snprintf(db, sizeof(db), "%s/graph.db", root);
    bool ok = pyp_write(root, "__init__.py", "") && (!parallel || pyp_pads(root, PYP_PADS));
    for (size_t i = 0; ok && i < count; i++) {
        ok = pyp_write(root, files[i].name, files[i].text);
    }
    cbm_store_t *store = ok ? pyp_index(root, db, parallel) : NULL;
    const char *rows =
        store ? pyp_rows(store,
                         "SELECT e.type || ' ' || replace(s.qualified_name, 'pyp.pkg.', '') || '>'"
                         " || replace(t.qualified_name, 'pyp.pkg.', '') FROM edges e"
                         " JOIN nodes s ON s.id = e.source_id JOIN nodes t ON t.id = e.target_id"
                         " WHERE e.properties = '" CBM_PY_PROTOCOL_EDGE_PROPS "' ORDER BY 1",
                         out)
              : "no index";
    cbm_store_close(store);
    th_rmtree(root);
    return rows;
}

#define ASSERT_PYP_EDGES(files, want)                                                              \
    do {                                                                                           \
        static char got_[PYP_TEXT];                                                                \
        ASSERT_STR_EQ(pyp_edges_of(files, sizeof(files) / sizeof((files)[0]), false, got_), want); \
        ASSERT_STR_EQ(pyp_edges_of(files, sizeof(files) / sizeof((files)[0]), true, got_), want);  \
    } while (0)

/* A Protocol is a class with typing's Protocol among its bases, whatever the file
 * calls it, and not one with a base that is called so. */
TEST(py_protocols_only_typings_protocol_counts) {
    static const pyp_file_t files[] = {
        {"wire.py", "from wirelib import Protocol\n\n\n"
                    "class Echo(Protocol):\n    def opened(self) -> None: ...\n"},
        {"wire2.py", "import wirelib\n\n\n"
                     "class Ping(wirelib.Protocol):\n    def opened(self) -> None: ...\n"},
        {"ui.py", "class Window:\n    def opened(self) -> None: ...\n"},
        {"shapes.py", "import typing as t\n"
                      "from typing import Protocol as Shape\n\n\n"
                      "class Store(Shape):\n    def load(self, key: str) -> str: ...\n\n\n"
                      "class Saver(t.Protocol):\n    def save(self, key: str) -> None: ...\n"},
        {"disk.py", "class Disk:\n"
                    "    def load(self, key: str) -> str: ...\n\n"
                    "    def save(self, key: str) -> None: ...\n"},
    };
    ASSERT_PYP_EDGES(files, "IMPLEMENTS disk.Disk>shapes.Saver\n"
                            "IMPLEMENTS disk.Disk>shapes.Store\n"
                            "OVERRIDE disk.Disk.load>shapes.Store.load\n"
                            "OVERRIDE disk.Disk.save>shapes.Saver.save\n");
    PASS();
}

/* Two Protocols name each other. Basket is no Cart because of `put`, so Person is
 * no Owner, although that is asked while Basket still counts as a Cart. Tray and
 * Guest differ from them in nothing but that `put` fits. */
TEST(py_protocols_an_open_answer_is_not_kept) {
    static const pyp_file_t files[] = {
        {"ports.py", "from typing import Protocol\n\n\n"
                     "class Cart(Protocol):\n"
                     "    def get_owner(self) -> 'Owner': ...\n\n"
                     "    def put(self, n: int) -> None: ...\n\n\n"
                     "class Owner(Protocol):\n    def cart(self) -> Cart: ...\n"},
        {"shop.py", "class Basket:\n"
                    "    def get_owner(self) -> 'Person': ...\n\n"
                    "    def put(self, n: str) -> None: ...\n\n\n"
                    "class Person:\n    def cart(self) -> Basket: ...\n\n\n"
                    "class Tray:\n"
                    "    def get_owner(self) -> 'Guest': ...\n\n"
                    "    def put(self, n: int) -> None: ...\n\n\n"
                    "class Guest:\n    def cart(self) -> Tray: ...\n"},
    };
    ASSERT_PYP_EDGES(files, "IMPLEMENTS shop.Guest>ports.Owner\n"
                            "IMPLEMENTS shop.Tray>ports.Cart\n"
                            "OVERRIDE shop.Guest.cart>ports.Owner.cart\n"
                            "OVERRIDE shop.Tray.get_owner>ports.Cart.get_owner\n"
                            "OVERRIDE shop.Tray.put>ports.Cart.put\n");
    PASS();
}

/* A name in an annotation is the class the file imports, not a class of the
 * project that has the name: `Amount` of the library is not known, so it is no
 * proof against `int`. The widget imported as `Sum` is known, and no `int`. */
TEST(py_protocols_annotations_mean_what_the_file_imports) {
    static const pyp_file_t files[] = {
        {"ledger.py", "from typing import Protocol\n\n"
                      "from moneylib import Amount\n"
                      "from . import widgets\n"
                      "from pkg.widgets import Amount as Sum\n\n\n"
                      "class Priced(Protocol):\n    def price(self) -> Amount: ...\n\n\n"
                      "class Summed(Protocol):\n    def sum(self) -> Sum: ...\n\n\n"
                      "class Drawn(Protocol):\n    def draw(self) -> widgets.Amount: ...\n"},
        {"widgets.py", "class Amount:\n    pass\n"},
        {"item.py", "from pkg.widgets import Amount\n\n\n"
                    "class Item:\n"
                    "    def price(self) -> int: ...\n\n"
                    "    def sum(self) -> int: ...\n\n"
                    "    def draw(self) -> int: ...\n\n\n"
                    "class Widget:\n"
                    "    def sum(self) -> Amount: ...\n\n"
                    "    def draw(self) -> Amount: ...\n"},
    };
    ASSERT_PYP_EDGES(files, "IMPLEMENTS item.Item>ledger.Priced\n"
                            "IMPLEMENTS item.Widget>ledger.Drawn\n"
                            "IMPLEMENTS item.Widget>ledger.Summed\n"
                            "OVERRIDE item.Item.price>ledger.Priced.price\n"
                            "OVERRIDE item.Widget.draw>ledger.Drawn.draw\n"
                            "OVERRIDE item.Widget.sum>ledger.Summed.sum\n");
    PASS();
}

/* A call of an `async def` gives a coroutine. It stands for a plain def only where
 * that one may hand out an awaitable, and the other way round; what is awaited
 * has to fit too. An `async def` that yields hands out its iterator itself. A name
 * that is not known (`Pending`) may stand for an awaitable, unless both give it or
 * it is a type variable. */
TEST(py_protocols_async_against_a_plain_def) {
    static const pyp_file_t files[] = {
        {"ports.py",
         "from collections.abc import AsyncIterator, Awaitable, Coroutine, Iterable\n"
         "from typing import Any, Optional, Protocol, TypeVar\n\n"
         "from weblib import Pending, Response\n\n"
         "T = TypeVar('T')\n_T_co = TypeVar('_T_co', covariant=True)\n\n\n"
         "class IteratorConfig: ...\n\n\n"
         "class Source(Protocol):\n    def rows(self) -> Iterable[int]: ...\n\n\n"
         "class Setup(Protocol):\n    def config(self) -> IteratorConfig: ...\n\n\n"
         "class Waits(Protocol):\n    def ready(self) -> Awaitable[int]: ...\n\n\n"
         "class Runs(Protocol):\n    def start(self) -> Coroutine[Any, Any, int]: ...\n\n\n"
         "class Maybe(Protocol):\n"
         "    def fetch(self) -> Optional[int | Awaitable[int]]: ...\n\n\n"
         "class Loose(Protocol):\n    def size(self) -> Any: ...\n\n\n"
         "class Stream(Protocol):\n    def items(self) -> AsyncIterator[int]: ...\n\n\n"
         "class Fetcher(Protocol):\n    def get(self) -> Response: ...\n\n\n"
         "class Starter(Protocol):\n    def begin(self) -> Pending: ...\n\n\n"
         "class Keeps(Protocol[T]):\n    def keep(self) -> T: ...\n\n\n"
         "class Pulls(Protocol[_T_co]):\n    def pull(self) -> _T_co: ...\n\n\n"
         "class Makes[Made](Protocol):\n    def make(self) -> Made: ...\n\n\n"
         "class Later(Protocol):\n    async def total(self) -> int: ...\n"},
        {"jobs.py", "from collections.abc import AsyncIterator, Awaitable, Coroutine, Iterable\n"
                    "from typing import Any\n\n"
                    "from weblib import Response\n\n"
                    "from pkg.ports import IteratorConfig\n\n\n"
                    "class AsyncJob:\n"
                    "    async def rows(self) -> Iterable[int]: ...\n\n"
                    "    async def config(self) -> IteratorConfig: ...\n\n"
                    "    async def ready(self) -> int: ...\n\n"
                    "    async def start(self) -> int: ...\n\n"
                    "    async def fetch(self) -> int: ...\n\n"
                    "    async def size(self) -> int: ...\n\n"
                    "    async def get(self) -> Response: ...\n\n"
                    "    async def begin(self) -> int: ...\n\n"
                    "    async def keep(self) -> int: ...\n\n"
                    "    async def pull(self) -> int: ...\n\n"
                    "    async def make(self) -> int: ...\n\n"
                    "    async def items(self) -> AsyncIterator[int]:\n        yield 1\n\n\n"
                    "class TextJob:\n"
                    "    async def ready(self) -> str: ...\n\n"
                    "    async def start(self) -> str: ...\n\n\n"
                    "class PlainRows:\n    def rows(self) -> Iterable[int]: ...\n\n"
                    "    def keep(self) -> int: ...\n\n"
                    "    def pull(self) -> int: ...\n\n"
                    "    def make(self) -> int: ...\n\n\n"
                    "class Handed:\n"
                    "    def total(self) -> Coroutine[Any, Any, int]: ...\n\n\n"
                    "class HandedText:\n    def total(self) -> Awaitable[str]: ...\n\n\n"
                    "class Listed:\n    def total(self) -> Iterable[int]: ...\n"},
    };
    ASSERT_PYP_EDGES(files, "IMPLEMENTS jobs.AsyncJob>ports.Loose\n"
                            "IMPLEMENTS jobs.AsyncJob>ports.Maybe\n"
                            "IMPLEMENTS jobs.AsyncJob>ports.Runs\n"
                            "IMPLEMENTS jobs.AsyncJob>ports.Starter\n"
                            "IMPLEMENTS jobs.AsyncJob>ports.Stream\n"
                            "IMPLEMENTS jobs.AsyncJob>ports.Waits\n"
                            "IMPLEMENTS jobs.Handed>ports.Later\n"
                            "IMPLEMENTS jobs.PlainRows>ports.Keeps\n"
                            "IMPLEMENTS jobs.PlainRows>ports.Makes\n"
                            "IMPLEMENTS jobs.PlainRows>ports.Pulls\n"
                            "IMPLEMENTS jobs.PlainRows>ports.Source\n"
                            "OVERRIDE jobs.AsyncJob.begin>ports.Starter.begin\n"
                            "OVERRIDE jobs.AsyncJob.fetch>ports.Maybe.fetch\n"
                            "OVERRIDE jobs.AsyncJob.items>ports.Stream.items\n"
                            "OVERRIDE jobs.AsyncJob.ready>ports.Waits.ready\n"
                            "OVERRIDE jobs.AsyncJob.size>ports.Loose.size\n"
                            "OVERRIDE jobs.AsyncJob.start>ports.Runs.start\n"
                            "OVERRIDE jobs.Handed.total>ports.Later.total\n"
                            "OVERRIDE jobs.PlainRows.keep>ports.Keeps.keep\n"
                            "OVERRIDE jobs.PlainRows.make>ports.Makes.make\n"
                            "OVERRIDE jobs.PlainRows.pull>ports.Pulls.pull\n"
                            "OVERRIDE jobs.PlainRows.rows>ports.Source.rows\n");
    PASS();
}

/* The graph keeps one node for a property, its last definition. The result of a
 * setter or a deleter is not the property's type. */
TEST(py_protocols_a_setter_has_no_type) {
    static const pyp_file_t files[] = {
        {"ports.py", "from typing import Protocol\n\n\n"
                     "class Titled(Protocol):\n    title: str\n\n"
                     "    def describe(self) -> str: ...\n\n\n"
                     "class Named(Protocol):\n"
                     "    @property\n    def title(self) -> str: ...\n\n"
                     "    @title.setter\n    def title(self, v: str) -> None: ...\n\n"
                     "    def explain(self) -> str: ...\n"},
        {"cards.py", "class Card:\n"
                     "    @property\n    def title(self) -> str: ...\n\n"
                     "    @title.setter\n    def title(self, v: str) -> None: ...\n\n"
                     "    def describe(self) -> str: ...\n\n\n"
                     "class Tag:\n"
                     "    @property\n    def title(self) -> str: ...\n\n"
                     "    @title.deleter\n    def title(self) -> None: ...\n\n"
                     "    def describe(self) -> str: ...\n\n\n"
                     "class Number:\n"
                     "    @property\n    def title(self) -> int: ...\n\n"
                     "    def describe(self) -> str: ...\n\n\n"
                     "class Plain:\n    title: str\n\n    def explain(self) -> str: ...\n"},
    };
    ASSERT_PYP_EDGES(files, "IMPLEMENTS cards.Card>ports.Titled\n"
                            "IMPLEMENTS cards.Plain>ports.Named\n"
                            "IMPLEMENTS cards.Tag>ports.Titled\n"
                            "OVERRIDE cards.Card.describe>ports.Titled.describe\n"
                            "OVERRIDE cards.Plain.explain>ports.Named.explain\n"
                            "OVERRIDE cards.Tag.describe>ports.Titled.describe\n");
    PASS();
}

/* A name is looked up as Python does it: in the class it stands in, in the
 * functions around it, in the module. A class inside another class is not seen
 * from outside. */
TEST(py_protocols_names_follow_the_scopes) {
    static const pyp_file_t files[] = {
        {"settings.py", "from typing import Protocol\n\n\n"
                        "class Config:\n    pass\n\n\n"
                        "class Closing(Protocol):\n    def shut(self) -> None: ...\n"},
        {"ports.py", "from typing import Protocol\n\n"
                     "from pkg.settings import Closing, Config\n\n\n"
                     "class Other:\n    class Config: ...\n\n    class Closing: ...\n\n\n"
                     "class Runner(Protocol):\n    def run(self, config: Config) -> None: ...\n\n\n"
                     "class Door(Closing, Protocol):\n    def knock(self) -> None: ...\n"},
        {"impl.py", "from pkg.ports import Other\n"
                    "from pkg.settings import Config\n\n\n"
                    "class Real:\n    def run(self, config: Config) -> None: ...\n\n\n"
                    "class Wrong:\n    def run(self, config: Other.Config) -> None: ...\n\n\n"
                    "class Own:\n    class Config: ...\n\n"
                    "    def run(self, config: Config) -> None: ...\n\n\n"
                    "def local():\n    class Config: ...\n\n"
                    "    class Local:\n        def run(self, config: Config) -> None: ...\n\n"
                    "    return Local\n\n\n"
                    "class Gate:\n    def knock(self) -> None: ...\n\n"
                    "    def shut(self) -> None: ...\n"},
    };
    ASSERT_PYP_EDGES(files, "IMPLEMENTS impl.Gate>ports.Door\n"
                            "IMPLEMENTS impl.Gate>settings.Closing\n"
                            "IMPLEMENTS impl.Real>ports.Runner\n"
                            "OVERRIDE impl.Gate.knock>ports.Door.knock\n"
                            "OVERRIDE impl.Gate.shut>settings.Closing.shut\n"
                            "OVERRIDE impl.Real.run>ports.Runner.run\n");
    PASS();
}

/* `Union[A, B]` is `A | B`: the order says nothing. */
TEST(py_protocols_union_in_any_order) {
    static const pyp_file_t files[] = {
        {"ports.py",
         "from typing import Protocol, Union\n\n\n"
         "class Codec(Protocol):\n"
         "    def turn(self, raw: Union[bytes, str]) -> Union[str, bytes, None]: ...\n"},
        {"codecs.py",
         "from typing import Optional, Union\n\n\n"
         "class Swapped:\n"
         "    def turn(self, raw: Union[str, bytes]) -> Union[bytes, str]: ...\n\n\n"
         "class Piped:\n"
         "    def turn(self, raw: str | bytes) -> Optional[Union[bytes, str]]: ...\n\n\n"
         "class Narrow:\n    def turn(self, raw: str) -> str: ...\n\n\n"
         "class Wider:\n"
         "    def turn(self, raw: Union[str, bytes]) -> Union[bytes, int]: ...\n"},
    };
    ASSERT_PYP_EDGES(files, "IMPLEMENTS codecs.Piped>ports.Codec\n"
                            "IMPLEMENTS codecs.Swapped>ports.Codec\n"
                            "OVERRIDE codecs.Piped.turn>ports.Codec.turn\n"
                            "OVERRIDE codecs.Swapped.turn>ports.Codec.turn\n");
    PASS();
}

/* A class is what its bases outside the project are, however far up they stand.
 * Bases like ABC make it neither a str nor an int. */
TEST(py_protocols_an_outer_base_of_a_base) {
    static const pyp_file_t files[] = {
        {"ports.py", "from typing import Protocol\n\n\n"
                     "class Painted(Protocol):\n    def colour(self) -> str: ...\n"},
        {"walls.py", "from abc import ABC\n"
                     "from enum import StrEnum\n\n\n"
                     "class BaseEnum(StrEnum):\n    pass\n\n\n"
                     "class Colour(BaseEnum):\n    RED = 'red'\n\n\n"
                     "class Shade(ABC):\n    pass\n\n\n"
                     "class Dark(Shade):\n    pass\n\n\n"
                     "class Wall:\n    def colour(self) -> Colour: ...\n\n\n"
                     "class Cave:\n    def colour(self) -> Dark: ...\n"},
    };
    ASSERT_PYP_EDGES(files, "IMPLEMENTS walls.Wall>ports.Painted\n"
                            "OVERRIDE walls.Wall.colour>ports.Painted.colour\n");
    PASS();
}

/* Every object has `__str__` and the like, written or not. A Protocol that asks
 * for nothing else would be satisfied by every class and links none. */
TEST(py_protocols_members_of_every_object) {
    static const pyp_file_t files[] = {
        {"ports.py", "from typing import Protocol\n\n\n"
                     "class Shown(Protocol):\n"
                     "    def __str__(self) -> str: ...\n\n"
                     "    def __repr__(self) -> str: ...\n\n"
                     "    def __eq__(self, other: object) -> bool: ...\n\n"
                     "    def __hash__(self) -> int: ...\n\n"
                     "    def show(self) -> None: ...\n\n\n"
                     "class Ordered(Protocol):\n"
                     "    def __lt__(self, other: object) -> bool: ...\n\n"
                     "    def show(self) -> None: ...\n\n\n"
                     "class Text(Protocol):\n    def __str__(self) -> str: ...\n"},
        {"views.py", "class View:\n    def show(self) -> None: ...\n\n\n"
                     "class Label:\n    def __str__(self) -> str: ...\n\n"
                     "    def show(self) -> None: ...\n\n\n"
                     "class Mutable:\n    __hash__ = None\n\n"
                     "    def show(self) -> None: ...\n"},
    };
    ASSERT_PYP_EDGES(files, "IMPLEMENTS views.Label>ports.Shown\n"
                            "IMPLEMENTS views.View>ports.Shown\n"
                            "OVERRIDE views.Label.__str__>ports.Shown.__str__\n"
                            "OVERRIDE views.Label.show>ports.Shown.show\n"
                            "OVERRIDE views.View.show>ports.Shown.show\n");
    PASS();
}

/* `self.a, self.b = a, b` assigns two attributes. */
TEST(py_protocols_attributes_of_a_tuple) {
    static const pyp_file_t files[] = {
        {"ports.py", "from typing import Protocol\n\n\n"
                     "class Pair(Protocol):\n    left: int\n    right: str\n\n"
                     "    def swap(self) -> None: ...\n"},
        {"pairs.py", "class Two:\n"
                     "    def __init__(self, left: int, right: str) -> None:\n"
                     "        self.left, self.right = left, right\n\n"
                     "    def swap(self) -> None: ...\n\n\n"
                     "class Deep:\n"
                     "    def __init__(self, both) -> None:\n"
                     "        (self.left, [self.right, *self.rest]) = both\n\n"
                     "    def swap(self) -> None: ...\n\n\n"
                     "class Body:\n    left, right = 1, 'x'\n\n"
                     "    def swap(self) -> None: ...\n\n\n"
                     "class One:\n"
                     "    def __init__(self, other, left: int, right: str) -> None:\n"
                     "        self.left, other.right = left, right\n\n"
                     "    def swap(self) -> None: ...\n"},
    };
    ASSERT_PYP_EDGES(files, "IMPLEMENTS pairs.Body>ports.Pair\n"
                            "IMPLEMENTS pairs.Deep>ports.Pair\n"
                            "IMPLEMENTS pairs.Two>ports.Pair\n"
                            "OVERRIDE pairs.Body.swap>ports.Pair.swap\n"
                            "OVERRIDE pairs.Deep.swap>ports.Pair.swap\n"
                            "OVERRIDE pairs.Two.swap>ports.Pair.swap\n");
    PASS();
}

/* `*args: Any, **kwargs: Any` after named parameters leaves open what follows
 * them. The named ones stay, and one of the two alone leaves nothing open. */
TEST(py_protocols_any_parameters_after_named_ones) {
    static const pyp_file_t files[] = {
        {"ports.py", "import typing as t\n"
                     "from typing import Any, Protocol\n\n\n"
                     "class Hook(Protocol):\n"
                     "    def hook(self, first: int, *args: Any, **kwargs: Any) -> None: ...\n\n\n"
                     "class Bare(Protocol):\n"
                     "    def hook(self, first: int, *args, **kwargs: t.Any) -> None: ...\n\n\n"
                     "class Half(Protocol):\n"
                     "    def hook(self, first: int, *args: Any) -> None: ...\n"},
        {"hooks.py",
         "class More:\n    def hook(self, first: int, second: str) -> None: ...\n\n\n"
         "class Flag:\n    def hook(self, first: int, *, flag: bool) -> None: ...\n\n\n"
         "class Exact:\n    def hook(self, first: int) -> None: ...\n\n\n"
         "class Fewer:\n    def hook(self) -> None: ...\n\n\n"
         "class OtherType:\n    def hook(self, first: str, second: str) -> None: ...\n\n\n"
         "class OtherName:\n    def hook(self, other: int) -> None: ...\n"},
    };
    ASSERT_PYP_EDGES(files, "IMPLEMENTS hooks.Exact>ports.Bare\n"
                            "IMPLEMENTS hooks.Exact>ports.Hook\n"
                            "IMPLEMENTS hooks.Flag>ports.Bare\n"
                            "IMPLEMENTS hooks.Flag>ports.Hook\n"
                            "IMPLEMENTS hooks.More>ports.Bare\n"
                            "IMPLEMENTS hooks.More>ports.Hook\n"
                            "OVERRIDE hooks.Exact.hook>ports.Bare.hook\n"
                            "OVERRIDE hooks.Exact.hook>ports.Hook.hook\n"
                            "OVERRIDE hooks.Flag.hook>ports.Bare.hook\n"
                            "OVERRIDE hooks.Flag.hook>ports.Hook.hook\n"
                            "OVERRIDE hooks.More.hook>ports.Bare.hook\n"
                            "OVERRIDE hooks.More.hook>ports.Hook.hook\n");
    PASS();
}

/* Protocols in layers, two in each, and every one names both of the layer below;
 * one class fits all. Returns the steps the links took. */
static uint64_t pyp_layer_steps(int layers) {
    static char ports[PYP_TEXT];
    static char got[PYP_TEXT];
    size_t n = (size_t)snprintf(ports, sizeof(ports),
                                "from typing import Protocol\n\n\n"
                                "class A0(Protocol):\n    def a0(self) -> None: ...\n\n\n"
                                "class B0(Protocol):\n    def b0(self) -> None: ...\n");
    for (int i = 1; i <= layers; i++) {
        n += (size_t)snprintf(ports + n, sizeof(ports) - n,
                              "\n\nclass A%d(A%d, B%d, Protocol): ...\n"
                              "\n\nclass B%d(A%d, B%d, Protocol): ...\n",
                              i, i - 1, i - 1, i, i - 1, i - 1);
    }
    const pyp_file_t files[] = {
        {"ports.py", ports},
        {"both.py", "class Both:\n"
                    "    def a0(self) -> None: ...\n\n"
                    "    def b0(self) -> None: ...\n"},
    };
    uint64_t before = atomic_load(&cbm_py_protocols_steps);
    pyp_edges_of(files, 2, false, got);
    uint64_t steps = atomic_load(&cbm_py_protocols_steps) - before;
    char top[64];
    snprintf(top, sizeof(top), "IMPLEMENTS both.Both>ports.B%d\n", layers);
    return strstr(got, top) ? steps : 0;
}

/* A base that several Protocols share is read once for each of them: twice the
 * layers, twice the Protocols with twice the bases, so four times the steps. Down
 * every path it would be 32 times. */
TEST(py_protocols_shared_bases_are_visited_once) {
    uint64_t five = pyp_layer_steps(5);
    uint64_t ten = pyp_layer_steps(10);
    printf("    steps %llu -> %llu\n", (unsigned long long)five, (unsigned long long)ten);
    ASSERT_GT((long long)five, 0);
    ASSERT_GT((long long)ten, 0);
    ASSERT_TRUE(ten <= five * 4);
    PASS();
}

/* The body of one method changes and nothing else: the file is repaired on the
 * store, and the Protocol's file is not read. */
TEST(py_protocols_body_edit_equals_full) {
#define PYP_DISK(body)                                                            \
    "from pkg.ports import Basket\n\n\n"                                          \
    "class StoreDisk:\n"                                                          \
    "    async def load(self, key: str) -> Basket:\n        " body "\n\n"         \
    "    async def save(self, basket: Basket, *, force: bool = False) -> None:\n" \
    "        ...\n"
    static const char edge[] = "IMPLEMENTS pyp.pkg.disk.StoreDisk>pyp.pkg.ports.Store ";
    ASSERT_TRUE(pyp_update_equals_full("disk.py", PYP_DISK("return Basket()"),
                                       PYP_DISK("basket = Basket()\n        return basket"), false,
                                       NULL, edge));
#undef PYP_DISK
    PASS();
}

SUITE(py_protocols) {
    RUN_TEST(py_protocols_link_the_classes_that_fit);
    RUN_TEST(py_protocols_link_the_classes_that_fit_parallel);
    RUN_TEST(py_protocols_store_twin_equals_full);
    RUN_TEST(py_protocols_repair_equals_full);
    RUN_TEST(py_protocols_update_of_a_class_equals_full);
    RUN_TEST(py_protocols_update_of_a_protocol_equals_full);
    RUN_TEST(py_protocols_only_typings_protocol_counts);
    RUN_TEST(py_protocols_an_open_answer_is_not_kept);
    RUN_TEST(py_protocols_annotations_mean_what_the_file_imports);
    RUN_TEST(py_protocols_async_against_a_plain_def);
    RUN_TEST(py_protocols_a_setter_has_no_type);
    RUN_TEST(py_protocols_names_follow_the_scopes);
    RUN_TEST(py_protocols_union_in_any_order);
    RUN_TEST(py_protocols_an_outer_base_of_a_base);
    RUN_TEST(py_protocols_members_of_every_object);
    RUN_TEST(py_protocols_attributes_of_a_tuple);
    RUN_TEST(py_protocols_any_parameters_after_named_ones);
    RUN_TEST(py_protocols_shared_bases_are_visited_once);
    RUN_TEST(py_protocols_body_edit_equals_full);
}
