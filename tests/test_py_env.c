/*
 * test_py_env.c -- library types read from the environment of a Python project
 * (src/pipeline/py_env.h). Each case runs on both routes of a full index.
 */
#include "test_framework.h"
#include "test_helpers.h"
#include "foundation/compat.h"
#include "foundation/compat_fs.h"
#include "mcp/mcp.h"
#include "pipeline/pipeline.h"
#include "pipeline/py_env.h"
#include "store/store.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#ifndef _WIN32
#include <unistd.h>
#endif

#define SITE ".venv/lib/python3.13/site-packages/"
#define ENV {".venv/pyvenv.cfg", "home = /usr/bin\n"}

typedef struct {
    const char *path;
    const char *text;
} pe_file_t;

/* A method of the project by the name of a library's: what a guess by the name
 * takes for `self.x.save()`. */
#define PE_DECOY_FILE {"app/decoy.py", "class Decoy:\n    def save(self):\n        return 1\n"}
static const pe_file_t PE_DECOY = PE_DECOY_FILE;
#define DECOY "app.decoy.Decoy.save"
#define PE_USE_SESSION                                                                \
    "from lib1 import Session\n\n\nclass Use:\n    def __init__(self, s: Session):\n" \
    "        self.s = s\n\n    def run(self):\n        self.s.save()\n"

static void pe_write(const char *root, const pe_file_t *files, int count) {
    for (int i = 0; i < count; i++) {
        (void)th_write_file(TH_PATH(root, files[i].path), files[i].text);
    }
}

/* Index `root` and list the CALLS, HTTP_CALLS and ASYNC_CALLS out of app.use.Use.run or app.use.run
 * as "__route__GET__/x app.x.y", sorted; "!" when something failed. Also counts
 * the nodes of a file in an environment. */
static void pe_calls(const char *root, bool parallel, char *out, size_t size, int *library_nodes) {
    for (int i = 0; parallel && i < 52; i++) {
        char name[64];
        char text[64];
        snprintf(name, sizeof(name), "fill/f%d.py", i);
        snprintf(text, sizeof(text), "def filler_%d():\n    return %d\n", i, i);
        (void)th_write_file(TH_PATH(root, name), text);
    }
    const char *old = getenv("CBM_WORKERS");
    char *saved = old ? strdup(old) : NULL;
    cbm_setenv("CBM_WORKERS", parallel ? "4" : "1", 1);
    char db[512];
    snprintf(db, sizeof(db), "%s/%s.db", root, parallel ? "par" : "seq");
    cbm_pipeline_t *p = cbm_pipeline_new(root, db, CBM_MODE_FULL);
    cbm_store_t *s = p && cbm_pipeline_run(p) == 0 ? cbm_store_open_path(db) : NULL;
    snprintf(out, size, "%s", s ? "" : "!");
    *library_nodes = -1;
    if (s) {
        const char *project = cbm_pipeline_project_name(p);
        char qn[512];
        snprintf(qn, sizeof(qn), "%s.app.use.Use.run", project);
        cbm_node_t run = {0};
        cbm_edge_t *edges = NULL;
        int n = 0;
        char names[16][256];
        int count = 0;
        bool found = cbm_store_find_node_by_qn(s, project, qn, &run) == CBM_STORE_OK;
        if (!found) {
            snprintf(qn, sizeof(qn), "%s.app.use.run", project);
            found = cbm_store_find_node_by_qn(s, project, qn, &run) == CBM_STORE_OK;
        }
        if (!found) {
            snprintf(out, size, "!");
        } else {
            static const char *const types[] = {"CALLS", "HTTP_CALLS", "ASYNC_CALLS"};
            size_t own = strlen(project);
            for (size_t k = 0; k < sizeof(types) / sizeof(types[0]); k++) {
                cbm_store_find_edges_by_source_type(s, run.id, types[k], &edges, &n);
                for (int i = 0; i < n && count < 16; i++) {
                    cbm_node_t t = {0};
                    if (cbm_store_find_node_by_id(s, edges[i].target_id, &t) == CBM_STORE_OK) {
                        bool inside = strncmp(t.qualified_name, project, own) == 0;
                        snprintf(names[count++], sizeof(names[0]), "%s",
                                 t.qualified_name + (inside ? own + 1 : 0));
                    }
                    cbm_node_free_fields(&t);
                }
                cbm_store_free_edges(edges, n);
                edges = NULL;
                n = 0;
            }
        }
        qsort(names, (size_t)count, sizeof(names[0]), (int (*)(const void *, const void *))strcmp);
        for (int i = 0; i < count; i++) {
            size_t at = strlen(out);
            snprintf(out + at, size - at, "%s%s", at ? " " : "", names[i]);
        }
        cbm_node_free_fields(&run);
        cbm_node_t *nodes = NULL;
        int total = 0;
        *library_nodes = 0;
        static const char *const labels[] = {"Class", "Function", "Method", "Module", "File"};
        for (size_t l = 0; l < sizeof(labels) / sizeof(labels[0]); l++) {
            if (cbm_store_find_nodes_by_label(s, project, labels[l], &nodes, &total) ==
                CBM_STORE_OK) {
                for (int i = 0; i < total; i++) {
                    *library_nodes +=
                        nodes[i].file_path && (strstr(nodes[i].file_path, "site-packages") ||
                                               strncmp(nodes[i].file_path, "lib1", 4) == 0);
                }
                cbm_store_free_nodes(nodes, total);
            }
        }
        cbm_store_close(s);
    }
    cbm_pipeline_free(p);
    if (saved) {
        cbm_setenv("CBM_WORKERS", saved, 1);
    } else {
        cbm_unsetenv("CBM_WORKERS");
    }
    free(saved);
}

/* The calls of app.use.run on both routes: `expected`, and no library node. */
static int pe_check(const pe_file_t *files, int count, const char *expected,
                    void (*prepare)(const char *root)) {
    for (int parallel = 0; parallel < 2; parallel++) {
        char *root = th_mktempdir("cbm_pyenv");
        ASSERT_NOT_NULL(root);
        pe_write(root, files, count);
        if (prepare) {
            prepare(root);
        }
        char calls[2048];
        int library_nodes = 0;
        pe_calls(root, parallel != 0, calls, sizeof(calls), &library_nodes);
        th_rmtree(root);
        ASSERT_STR_EQ(calls, expected);
        ASSERT_EQ(library_nodes, 0);
    }
    return 0;
}
#define PE_CHECK(files, expected, prepare)                                                       \
    ASSERT_EQ(pe_check(files, (int)(sizeof(files) / sizeof((files)[0])), expected, prepare), 0); \
    PASS()

/* An object a library function returns: its method is the library's, whatever
 * the project has under that name. */
TEST(py_env_library_method_is_no_project_method) {
    const pe_file_t files[] = {
        ENV,
        PE_DECOY,
        {SITE "lib1/__init__.py", "from .core import connect\n"},
        {SITE "lib1/core.py", "class Session:\n    def save(self) -> None: ...\n\n\n"
                              "def connect() -> Session:\n    return Session()\n"},
        {"app/use.py",
         "from lib1 import connect\n\n\nclass Use:\n    def __init__(self):\n"
         "        self.s = connect()\n\n    def run(self):\n        self.s.save()\n"}};
    PE_CHECK(files, "", NULL);
}

/* The same through a class the project imports, and through its base in another
 * module, which a star re-exports. */
TEST(py_env_inherited_library_method) {
    const pe_file_t files[] = {
        ENV,
        PE_DECOY,
        {SITE "lib1/__init__.py", "from .api import *\n"},
        {SITE "lib1/api.py", "from .base import Base\n\n\nclass Model(Base):\n    pass\n"},
        {SITE "lib1/base.py", "class Base:\n    def save(self) -> None: ...\n"},
        {"app/use.py", "from lib1 import Model\n\n\nclass Use(Model):\n"
                       "    def run(self):\n        self.save()\n"}};
    PE_CHECK(files, "", NULL);
}

/* A method the project gives its class over a library base stays the target. */
TEST(py_env_own_method_over_a_library_base) {
    const pe_file_t files[] = {
        ENV,
        PE_DECOY,
        {SITE "lib1/__init__.py", "class Model:\n    def copy(self) -> \"Model\": ...\n"},
        {"app/model.py", "from lib1 import Model\n\n\nclass Own(Model):\n"
                         "    def save(self):\n        return 3\n"},
        {"app/use.py", "from app.model import Own\n\n\ndef run():\n    Own().save()\n"}};
    PE_CHECK(files, "app.model.Own app.model.Own.save", NULL);
}

/* A project function in another file returns a library's class. */
TEST(py_env_project_function_returns_library_class) {
    const pe_file_t files[] = {
        ENV,
        PE_DECOY,
        {SITE "lib1/__init__.py", "from .core import Session\n"},
        {SITE "lib1/core.py", "class Session:\n    def save(self) -> None: ...\n"},
        {"app/db.py", "from lib1 import Session\n\n\ndef open_db() -> Session:\n"
                      "    return Session()\n"},
        {"app/use.py", "from app.db import open_db\n\n\nclass Use:\n    def __init__(self):\n"
                       "        self.s = open_db()\n\n    def run(self):\n"
                       "        self.s.save()\n"}};
    PE_CHECK(files, "", NULL);
}

/* PEP 561: the stubs package is read, not the source. Its `make` returns a class
 * without `save`; the source's has one. */
TEST(py_env_stubs_package_before_source) {
    const pe_file_t files[] = {
        ENV,
        {SITE "lib1/__init__.py", "def make():\n    return 1\n"},
        {SITE "lib1-stubs/__init__.pyi",
         "class Session:\n    def save(self) -> None: ...\n\ndef make() -> Session: ...\n"},
        PE_DECOY,
        {"app/use.py", "from lib1 import make\n\n\nclass Use:\n    def __init__(self):\n"
                       "        self.s = make()\n\n    def run(self):\n        self.s.save()\n"}};
    PE_CHECK(files, "", NULL);
}

/* The project's own package has the library's name: the project's is meant. */
TEST(py_env_own_package_before_library) {
    const pe_file_t files[] = {
        ENV,
        PE_DECOY,
        {SITE "shared/__init__.py", "class Session:\n    def save(self) -> None: ...\n"},
        {"shared/__init__.py", "class Session:\n    def save(self):\n        return 4\n"},
        {"app/use.py", "from shared import Session\n\n\ndef run(s: Session):\n    s.save()\n"}};
    PE_CHECK(files, "shared.Session.save", NULL);
}

/* A library's inner module `lib1.helpers` is not what a sibling imports as
 * `helpers`. */
TEST(py_env_library_submodule_shadows_nothing) {
    const pe_file_t files[] = {
        ENV,
        PE_DECOY,
        {SITE "lib1/__init__.py", "from .helpers import Session\n"},
        {SITE "lib1/helpers.py", "class Session:\n    def save(self) -> None: ...\n"},
        {"other.py", "from lib1 import Session\n"},
        {"helpers/__init__.py", "from .impl import Worker\n"},
        {"helpers/impl.py", "class Worker:\n    def start(self):\n        return 5\n"},
        {"app/use.py", "from helpers import Worker\n\n\ndef run(w: Worker):\n    w.start()\n"}};
    PE_CHECK(files, "helpers.impl.Worker.start", NULL);
}

#ifndef _WIN32
/* node_modules: outside of the environment and not indexed itself. */
static void pe_link_outside(const char *root) {
    (void)th_write_file(TH_PATH(root, "node_modules/out/secret.py"),
                        "class Session:\n    def save(self) -> None: ...\n");
    char target[1024];
    char link[1024];
    snprintf(target, sizeof(target), "%s/node_modules/out/secret.py", root);
    snprintf(link, sizeof(link), "%s/" SITE "lib1.py", root);
    (void)symlink(target, link);
    /* a directory link with regular files behind it */
    snprintf(target, sizeof(target), "%s/node_modules/out", root);
    snprintf(link, sizeof(link), "%s/" SITE "lib2", root);
    (void)symlink(target, link);
}

/* A link out of the environment is not followed: the call is resolved as
 * without an environment (main guesses by the name). */
TEST(py_env_link_out_of_the_environment_is_not_read) {
    const pe_file_t files[] = {
        ENV,
        PE_DECOY,
        {SITE "keep.py", "x = 1\n"},
        {"app/use.py", "from lib2.secret import Session as Two\n" PE_USE_SESSION}};
    PE_CHECK(files, DECOY, pe_link_outside);
}
#endif

static void pe_write_large(const char *root) {
    size_t size = (size_t)1100 * 1024;
    char *text = malloc(size + 1);
    if (!text) {
        return;
    }
    static const char head[] = "class Session:\n    def save(self) -> None: ...\n#";
    memset(text, 'x', size);
    memcpy(text, head, sizeof(head) - 1);
    text[size] = '\0';
    (void)th_write_file(TH_PATH(root, SITE "lib1.py"), text);
    free(text);
}

/* A file over 1 MB is not read. */
TEST(py_env_large_file_is_not_read) {
    const pe_file_t files[] = {ENV, PE_DECOY, {"app/use.py", PE_USE_SESSION}};
    PE_CHECK(files, DECOY, pe_write_large);
}

/* A directory of that layout without a pyvenv.cfg is no environment. */
TEST(py_env_needs_an_environment) {
    const pe_file_t files[] = {
        PE_DECOY,
        {SITE "lib1.py", "class Session:\n    def save(self) -> None: ...\n"},
        {"app/use.py", PE_USE_SESSION}};
    PE_CHECK(files, DECOY, NULL);
}

/* The environment of an inner project, under another name. */
TEST(py_env_beside_an_inner_pyproject) {
    const pe_file_t files[] = {PE_DECOY,
                               {"server/pyproject.toml", "[project]\nname = \"server\"\n"},
                               {"server/env313/pyvenv.cfg", "home = /usr/bin\n"},
                               {"server/env313/lib/python3.13/site-packages/lib1.py",
                                "class Session:\n    def save(self) -> None: ...\n"},
                               {"app/use.py", PE_USE_SESSION}};
    PE_CHECK(files, "", NULL);
}

/* The overloads under TYPE_CHECKING choose by what stands in the call: the class
 * given for type[T] is the result, a class of the same method name is not. */
#define PE_TREE                                                                            \
    "from typing import TYPE_CHECKING, Any, TypeVar, overload\n\nT = TypeVar(\"T\")\n\n\n" \
    "class Widget: ...\n\n\nclass Node:\n    if TYPE_CHECKING:\n\n        @overload\n"     \
    "        def one(self, selector: str) -> Widget: ...\n\n        @overload\n"           \
    "        def one(self, selector: type[T]) -> T: ...\n\n        @overload\n"            \
    "        def one(self, selector: str, kind: type[T]) -> T: ...\n\n"                    \
    "    def one(self, selector, kind=None): ...\n\n    @overload\n"                       \
    "    def loose(self, kind: Any) -> Any: ...\n\n    @overload\n"                        \
    "    def loose(self, kind: type[T]) -> T: ...\n\n    def loose(self, kind): ...\n"
static const pe_file_t PE_EDITORS = {"app/editors.py",
                                     "class Editor:\n    def focus(self):\n        return 1\n\n\n"
                                     "class Other:\n    def focus(self):\n        return 2\n"};
#define PE_USE_TREE(call)                                                        \
    {"app/use.py", "from app.editors import Editor\nfrom lib1 import Node\n\n\n" \
                   "class Use(Node):\n    def run(self, editor):\n        " call "\n"}
#define PE_TREE_CASE(name, call, expected)                                                         \
    TEST(name) {                                                                                   \
        const pe_file_t files[] = {ENV, PE_EDITORS, {SITE "lib1.py", PE_TREE}, PE_USE_TREE(call)}; \
        PE_CHECK(files, expected, NULL);                                                           \
    }
PE_TREE_CASE(py_env_class_given_is_the_result, "self.one(Editor).focus()",
             "app.editors.Editor.focus")
PE_TREE_CASE(py_env_class_given_after_a_string, "self.one(\"#e\", Editor).focus()",
             "app.editors.Editor.focus")
PE_TREE_CASE(py_env_class_given_by_keyword, "self.one(\"#e\", kind=Editor).focus()",
             "app.editors.Editor.focus")
/* nothing tells what comes back */
PE_TREE_CASE(py_env_value_given_gives_no_class, "self.one(editor).focus()", "")
PE_TREE_CASE(py_env_any_overload_first_gives_no_class, "self.loose(Editor).focus()", "")

/* A field declared by a descriptor is, on an instance, what its `__get__` returns,
 * with T from the brackets. */
#define PE_ORM                                                                             \
    {SITE "orm/__init__.py", "from .base import Column as Column\n"},                      \
        {SITE "orm/kinds.py", "from typing import TypeVar\n\nT_co = TypeVar(\"T_co\")\n"}, \
        {SITE "orm/base.py",                                                               \
         "from typing import Any, Generic, Iterator, TypeVar, overload\n\n"                \
         "from .kinds import T_co\n\nRow = TypeVar(\"Row\", default=T_co)\n\n\n"           \
         "class Operators(Generic[T_co]):\n    def label(self) -> None: ...\n\n\n"         \
         "class Column(Operators[T_co]):\n"                                                \
         "    @overload\n    def __get__(self, instance: None, owner: Any) -> "            \
         "Operators[T_co]: ...\n\n"                                                        \
         "    @overload\n    def __get__(self, instance: object, owner: Any) -> "          \
         "T_co: ...\n\n"                                                                   \
         "    def __get__(self, instance, owner): ...\n\n\n"                               \
         "class Rows(Generic[T_co]):\n    def first(self) -> T_co | None: ...\n\n"         \
         "    def all(self) -> list[T_co]: ...\n\n"                                        \
         "    def unique(self) -> \"Rows[T_co]\": ...\n\n\n"                               \
         "class Found(Generic[T_co, Row]):\n    def __iter__(self) -> Iterator[Row]: ...\n"}
#define PE_MODELS                                                                   \
    {"app/models.py", "from typing import Optional\n\nfrom orm import Column\n\n\n" \
                      "class Team:\n    def save(self):\n        return 1\n\n"      \
                      "    def label(self):\n        return 2\n\n\n"                \
                      "class Player:\n    team: Column[Team]\n"                     \
                      "    maybe: Column[Optional[\"Team\"]]\n"                     \
                      "    teams: Column[list[\"Team\"]]\n    name: Column[str]\n"}
#define PE_ORM_CASE(name, body, expected)                                                          \
    TEST(name) {                                                                                   \
        const pe_file_t files[] = {ENV,                                                            \
                                   PE_DECOY,                                                       \
                                   PE_ORM,                                                         \
                                   PE_MODELS,                                                      \
                                   {"app/use.py", "from app.models import Player, Team\n"          \
                                                  "from orm.base import Found, Rows\n\n\n" body}}; \
        PE_CHECK(files, expected, NULL);                                                           \
    }
PE_ORM_CASE(py_env_descriptor_field, "def run(p: Player):\n    p.team.save()\n",
            "app.models.Team.save")
PE_ORM_CASE(py_env_descriptor_field_or_none, "def run(p: Player):\n    p.maybe.save()\n",
            "app.models.Team.save")
PE_ORM_CASE(py_env_descriptor_field_of_many,
            "def run(p: Player):\n    for t in p.teams:\n        t.save()\n",
            "app.models.Team.save")
/* the class itself gets something else from the descriptor */
PE_ORM_CASE(py_env_descriptor_of_the_class, "def run():\n    Player.team.label()\n", "")
/* a class with its argument in the annotation */
PE_ORM_CASE(py_env_annotated_argument,
            "def run(rows: Rows[Team]):\n    rows.unique().first().save()\n",
            "app.models.Team.save")
PE_ORM_CASE(py_env_annotated_variable,
            "def run(source):\n    rows: Rows[Team] = source()\n"
            "    for t in rows.all():\n        t.save()\n",
            "app.models.Team.save")

/* `Found[Team]` leaves out an argument that has a default: the rows are teams. */
PE_ORM_CASE(py_env_annotated_argument_left_out,
            "def run(found: Found[Team]):\n    for t in found:\n        t.save()\n",
            "app.models.Team.save")

/* A descriptor of the project itself needs no environment. */
TEST(py_env_own_descriptor) {
    const pe_file_t files[] = {
        PE_DECOY,
        {"app/fields.py", "from typing import Generic, TypeVar\n\nT = TypeVar(\"T\")\n\n\n"
                          "class Link(Generic[T]):\n    def __get__(self, instance, owner) -> T:\n"
                          "        return instance\n"},
        {"app/models.py", "from app.fields import Link\n\n\nclass Team:\n    def save(self):\n"
                          "        return 1\n\n\nclass Player:\n    team: Link[Team]\n"},
        {"app/use.py", "from app.models import Player\n\n\ndef run(p: Player):\n"
                       "    p.team.save()\n"}};
    PE_CHECK(files, "app.models.Team.save", NULL);
}

/* Of `Session | Client` the project's own method is the target. */
TEST(py_env_union_with_a_library_class) {
    const pe_file_t files[] = {
        ENV,
        {SITE "lib1.py", "class Session:\n    def save(self) -> None: ...\n"},
        {"app/client.py", "class Client:\n    def save(self):\n        return 1\n"},
        {"app/use.py", "from app.client import Client\nfrom lib1 import Session\n\n\nclass Use:\n"
                       "    def __init__(self, s: Session | Client):\n        self.s = s\n\n"
                       "    def run(self):\n        self.s.save()\n"}};
    PE_CHECK(files, "app.client.Client.save", NULL);
}

/* A request through a library's client is an HTTP call with and without the verb in
 * the method's name; the client's constructor is none. */
#define PE_HTTPX                                                                   \
    "class Client:\n    def __init__(self, base_url: str = \"\") -> None: ...\n\n" \
    "    def get(self, url: str) -> None: ...\n\n"                                 \
    "    def request(self, method: str, url: str) -> None: ...\n"
#define PE_HTTP_CASE(name, call, expected)                                                       \
    TEST(name) {                                                                                 \
        const pe_file_t files[] = {ENV,                                                          \
                                   {SITE "httpx.py", PE_HTTPX},                                  \
                                   {"app/use.py",                                                \
                                    "from httpx import Client\n\n\nclass Use:\n"                 \
                                    "    def __init__(self, c: Client):\n        self.c = c\n\n" \
                                    "    def run(self):\n        " call "\n"}};                  \
        PE_CHECK(files, expected, NULL);                                                         \
    }
PE_HTTP_CASE(py_env_http_verb_method, "self.c.get(\"/orders\")", "__route__GET__/orders")
PE_HTTP_CASE(py_env_http_request_method, "self.c.request(\"DELETE\", \"/api/orders\")",
             "__route__ANY__/api/orders")
/* A message library's method that sends nothing is no message. */
TEST(py_env_message_library_call) {
    const pe_file_t files[] = {
        ENV,
        {SITE "dramatiq.py", "class Broker:\n    def get_actor(self, name: str) -> None: ...\n"},
        {"app/use.py", "from dramatiq import Broker\n\n\nclass Use:\n"
                       "    def __init__(self, b: Broker):\n        self.b = b\n\n"
                       "    def run(self):\n        self.b.get_actor(\"orders.send\")\n"}};
    PE_CHECK(files, "", NULL);
}
PE_HTTP_CASE(py_env_http_client_constructor, "self.c = Client(\"http://test\")", "")

/* A class one library takes from another is the other's. */
TEST(py_env_class_of_another_library) {
    const pe_file_t files[] = {
        ENV,
        PE_DECOY,
        {SITE "lib1/__init__.py", "from lib2.core import Session as Session\n"},
        {SITE "lib2/__init__.py", ""},
        {SITE "lib2/core.py", "class Session:\n    def save(self) -> None: ...\n"},
        {"app/use.py", PE_USE_SESSION}};
    PE_CHECK(files, "", NULL);
}

/* The library under another name in the importing file. */
#define PE_ALIAS_CASE(name, line, make)                                                   \
    TEST(name) {                                                                          \
        const pe_file_t files[] = {                                                       \
            ENV,                                                                          \
            PE_DECOY,                                                                     \
            {SITE "lib1/__init__.py", "from .core import Session, connect\n"},            \
            {SITE "lib1/core.py", "class Session:\n    def save(self) -> None: ...\n\n\n" \
                                  "def connect() -> Session: ...\n"},                     \
            {"app/use.py",                                                                \
             line "\n\n\nclass Use:\n    def __init__(self):\n        self.s = " make     \
                  "\n\n    def run(self):\n        self.s.save()\n"}};                    \
        PE_CHECK(files, "", NULL);                                                        \
    }
PE_ALIAS_CASE(py_env_module_alias, "import lib1 as L", "L.connect()")
PE_ALIAS_CASE(py_env_function_alias, "from lib1 import connect as c", "c()")
PE_ALIAS_CASE(py_env_class_alias, "from lib1 import Session as S", "S()")

/* The digest of `files` in a directory of their own; "" without an environment. */
static void pe_digest(const pe_file_t *files, int count, char out[CBM_SHA256_HEX_LEN + 1]) {
    char *root = th_mktempdir("cbm_pyenv");
    out[0] = '\0';
    if (root) {
        const cbm_file_info_t source = {.rel_path = "app/use.py", .language = CBM_LANG_PYTHON};
        pe_write(root, files, count);
        if (!cbm_py_env_digest(root, &source, 1, out, NULL, 0)) {
            out[0] = '\0';
        }
        th_rmtree(root);
    }
}

/* Equal environments in two places have one digest; a version, a package less and
 * the files of a package installed from a directory change it; a date does not. */
TEST(py_env_digest_is_of_the_content) {
#define PE_LIB(version)                 \
    ENV, {SITE "lib1/__init__.py", ""}, \
        {SITE "lib1-" version ".dist-info/RECORD", "lib1/__init__.py,a,0\n"}
#define PE_LOCAL(hash)                                                \
    PE_LIB("1.0"), {SITE "lib1-1.0.dist-info/direct_url.json", "{}"}, \
        {SITE "lib1-1.0.dist-info/RECORD", "lib1/__init__.py," hash ",0\n"}
#define PE_DIGEST(out, ...)                                             \
    char out[CBM_SHA256_HEX_LEN + 1];                                   \
    do {                                                                \
        const pe_file_t files[] = {__VA_ARGS__};                        \
        pe_digest(files, (int)(sizeof(files) / sizeof(files[0])), out); \
    } while (0)
    PE_DIGEST(one, PE_LIB("1.0"));
    PE_DIGEST(same, PE_LIB("1.0"));
    PE_DIGEST(newer, PE_LIB("1.1"));
    PE_DIGEST(empty, ENV, {SITE "README.txt", ""});
    PE_DIGEST(local, PE_LOCAL("a"));
    PE_DIGEST(edited, PE_LOCAL("b"));
    PE_DIGEST(none, PE_DECOY_FILE);
    ASSERT_EQ(strlen(one), CBM_SHA256_HEX_LEN);
    ASSERT_STR_EQ(one, same);
    ASSERT_STR_NEQ(one, newer);
    ASSERT_STR_NEQ(one, empty);
    ASSERT_STR_NEQ(local, edited);
    ASSERT_STR_EQ(none, "");
    PASS();
}

/* An upgraded environment keeps the directory of the old Python: pyvenv.cfg says
 * which one is in use. */
TEST(py_env_version_in_use) {
    const pe_file_t files[] = {
        {".venv/pyvenv.cfg", "home = /usr/bin\nversion = 3.13.2\n"},
        PE_DECOY,
        {SITE "lib2/__init__.py", "from typing import Generic, TypeVar\n\nT = TypeVar('T')\n\n\n"
                                  "class Box(Generic[T]):\n    def first(self) -> T: ...\n"},
        {".venv/lib/python3.12/site-packages/lib2/__init__.py",
         "class Box:\n    def first(self) -> int: ...\n"},
        {"app/models.py", "class Team:\n    def save(self):\n        return 1\n"},
        {"app/use.py", "from lib2 import Box\n\nfrom app.models import Team\n\n\n"
                       "def run(box: Box[Team]):\n    box.first().save()\n"}};
    PE_CHECK(files, "app.models.Team.save", NULL);
}

/* Index `root` when asked to, then whether index_status says `line` of its libraries. */
static bool pe_status(const char *root, bool index, const char *line) {
    cbm_pipeline_t *p = cbm_pipeline_new(root, NULL, CBM_MODE_FULL);
    cbm_mcp_server_t *srv = cbm_mcp_server_new(NULL);
    bool ok = p && srv && (!index || cbm_pipeline_run(p) == 0);
    if (ok) {
        char args[512];
        char want[512];
        snprintf(args, sizeof(args), "{\"project\":\"%s\",\"format\":\"tree\"}",
                 cbm_pipeline_project_name(p));
        snprintf(want, sizeof(want), line ? "python_libraries: \\\"%s\\\"" : "python_libraries",
                 line);
        char *said = cbm_mcp_handle_tool(srv, "index_status", args);
        ok = said && strstr(said, "root_path") && (strstr(said, want) != NULL) == (line != NULL);
        if (!ok) {
            printf("  [py env] want %s\n  got %s\n", want, said ? said : "nothing");
        }
        free(said);
    }
    cbm_mcp_server_free(srv);
    cbm_pipeline_free(p);
    return ok;
}

/* index_status names the environment, and says when the index has not read the one
 * that is there now. A project without Python has no such line. */
TEST(py_env_in_index_status) {
#define PE_NONE                                                                    \
    "none found; calls through library types may be missing or guessed. Create a " \
    "virtual environment in the project and index again"
#define PE_OTHER "; not what the index was built with, index again"
#define PE_INNER "srv/.venv/lib/python3.12/site-packages/lib1-1.0.dist-info/METADATA"
    static const pe_file_t use = {"app/use.py", "def run():\n    return 1\n"};
    static const pe_file_t inner = {"srv/pyproject.toml", "[project]\nname = \"srv\"\n"};
    static const pe_file_t env[] = {{"srv/.venv/pyvenv.cfg", "version = 3.12.1\n"},
                                    {PE_INNER, "Name: lib1\n"}};
    static const pe_file_t more = {
        "srv/.venv/lib/python3.12/site-packages/lib2-1.0.dist-info/METADATA", "Name: lib2\n"};
    static const pe_file_t other = {"main.go", "package main\n\nfunc main() {}\n"};
    char *tmp = th_mktempdir("cbm_pyenv_status");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    snprintf(dir, sizeof(dir), "%s", tmp);
    char root[600];
    char go[600];
    char cache[600];
    snprintf(root, sizeof(root), "%s/project", dir);
    snprintf(go, sizeof(go), "%s/go", dir);
    snprintf(cache, sizeof(cache), "%s/cache", dir);
    const char *old = getenv("CBM_CACHE_DIR");
    char *saved = old ? strdup(old) : NULL;
    bool ready = th_mkdir_p(cache) == 0;
    cbm_setenv("CBM_CACHE_DIR", cache, 1);
    pe_write(root, &use, 1);
    pe_write(root, &inner, 1);
    pe_write(go, &other, 1);
    bool none = pe_status(root, true, PE_NONE);
    pe_write(root, env, 2);
    bool made = pe_status(root, false, "srv/.venv, Python 3.12, 1 package" PE_OTHER);
    bool read = pe_status(root, true, "srv/.venv, Python 3.12, 1 package");
    pe_write(root, &more, 1);
    bool added = pe_status(root, false, "srv/.venv, Python 3.12, 2 packages" PE_OTHER);
    (void)th_rmtree(TH_PATH(root, "srv/.venv"));
    bool gone = pe_status(root, false,
                          "none found; the index was built with one that is gone, index again");
    bool no_python = pe_status(go, true, NULL);
    if (saved) {
        cbm_setenv("CBM_CACHE_DIR", saved, 1);
    } else {
        cbm_unsetenv("CBM_CACHE_DIR");
    }
    free(saved);
    th_rmtree(dir);
    ASSERT_TRUE(ready);
    ASSERT_TRUE(none);
    ASSERT_TRUE(made);
    ASSERT_TRUE(read);
    ASSERT_TRUE(added);
    ASSERT_TRUE(gone);
    ASSERT_TRUE(no_python);
    PASS();
}

SUITE(py_env) {
    RUN_TEST(py_env_library_method_is_no_project_method);
    RUN_TEST(py_env_inherited_library_method);
    RUN_TEST(py_env_own_method_over_a_library_base);
    RUN_TEST(py_env_project_function_returns_library_class);
    RUN_TEST(py_env_stubs_package_before_source);
    RUN_TEST(py_env_own_package_before_library);
    RUN_TEST(py_env_library_submodule_shadows_nothing);
#ifndef _WIN32
    RUN_TEST(py_env_link_out_of_the_environment_is_not_read);
#endif
    RUN_TEST(py_env_large_file_is_not_read);
    RUN_TEST(py_env_needs_an_environment);
    RUN_TEST(py_env_beside_an_inner_pyproject);
    RUN_TEST(py_env_class_given_is_the_result);
    RUN_TEST(py_env_class_given_after_a_string);
    RUN_TEST(py_env_class_given_by_keyword);
    RUN_TEST(py_env_value_given_gives_no_class);
    RUN_TEST(py_env_any_overload_first_gives_no_class);
    RUN_TEST(py_env_union_with_a_library_class);
    RUN_TEST(py_env_descriptor_field);
    RUN_TEST(py_env_descriptor_field_or_none);
    RUN_TEST(py_env_descriptor_field_of_many);
    RUN_TEST(py_env_descriptor_of_the_class);
    RUN_TEST(py_env_annotated_argument);
    RUN_TEST(py_env_annotated_variable);
    RUN_TEST(py_env_annotated_argument_left_out);
    RUN_TEST(py_env_own_descriptor);
    RUN_TEST(py_env_class_of_another_library);
    RUN_TEST(py_env_module_alias);
    RUN_TEST(py_env_function_alias);
    RUN_TEST(py_env_class_alias);
    RUN_TEST(py_env_http_verb_method);
    RUN_TEST(py_env_http_request_method);
    RUN_TEST(py_env_http_client_constructor);
    RUN_TEST(py_env_message_library_call);
    RUN_TEST(py_env_digest_is_of_the_content);
    RUN_TEST(py_env_version_in_use);
    RUN_TEST(py_env_in_index_status);
}
