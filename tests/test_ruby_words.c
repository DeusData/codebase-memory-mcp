/*
 * test_ruby_words.c -- lone words in Ruby: `config`, `helper.run`, `opts[:x]`.
 *
 * A word without arguments is a local variable or a call on self. Ruby's parser
 * decides which (a name is a local from its first assignment on, in the order of
 * the text), and the order of the class's ancestors decides what it calls. The
 * resolver draws a call only where both are proven, and nothing elsewhere.
 *
 * The targets and the local-or-call rows agree with ruby 2.6.10, which ran them;
 * the rows marked "2.7+" or later use newer syntax and follow the language
 * documentation. Where the order is not proven a row expects no edge, whatever
 * ruby calls there. Each word has a namesake in a type that no row may reach.
 */
#include "../src/foundation/compat.h"
#include "test_framework.h"
#include "test_helpers.h"
#include "cbm.h"
#include "lsp/lsp_work.h"
#include "lsp/ruby_lsp.h"
#include "pipeline/pipeline.h"
#include "pipeline/pipeline_internal.h"
#include "sqlite3.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* ── Helpers ─────────────────────────────────────────────────────────── */

static int rw_index(const char *repo, const char *db, const char *workers) {
    const char *saved = getenv("CBM_WORKERS");
    char *copy = saved ? strdup(saved) : NULL;
    if (workers) {
        cbm_setenv("CBM_WORKERS", workers, 1);
    }
    int rc = -1;
    cbm_pipeline_t *p = cbm_pipeline_new(repo, db, CBM_MODE_FULL);
    if (p) {
        rc = cbm_pipeline_run(p);
        cbm_pipeline_free(p);
    }
    if (copy) {
        cbm_setenv("CBM_WORKERS", copy, 1);
        free(copy);
    } else {
        cbm_unsetenv("CBM_WORKERS");
    }
    return rc;
}

/* How many `type` edges lead from the node whose QN ends in `.src` to one whose
 * QN ends in `.tgt` ("%" in `tgt`: any), by `strategy` (NULL: by any). */
static int rw_count(const char *db, const char *type, const char *src, const char *tgt,
                    const char *strategy) {
    sqlite3 *h = NULL;
    sqlite3_stmt *st = NULL;
    int n = -1;
    const char *sql = "SELECT count(*) FROM edges e JOIN nodes s ON s.id = e.source_id "
                      "JOIN nodes t ON t.id = e.target_id WHERE e.type = ?1 "
                      "AND s.qualified_name LIKE '%.' || ?2 AND t.qualified_name LIKE '%.' || ?3 "
                      "AND (?4 IS NULL OR json_extract(e.properties, '$.strategy') = ?4)";
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READONLY, NULL) == SQLITE_OK &&
        sqlite3_prepare_v2(h, sql, -1, &st, NULL) == SQLITE_OK) {
        sqlite3_bind_text(st, 1, type, -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(st, 2, src, -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(st, 3, tgt, -1, SQLITE_TRANSIENT);
        if (strategy) {
            sqlite3_bind_text(st, 4, strategy, -1, SQLITE_TRANSIENT);
        } else {
            sqlite3_bind_null(st, 4);
        }
        if (sqlite3_step(st) == SQLITE_ROW) {
            n = sqlite3_column_int(st, 0);
        }
    }
    sqlite3_finalize(st);
    sqlite3_close(h);
    return n;
}

/* CALLS and USAGE edges as sorted lines: what two indexes of one tree agree on. */
static char *rw_state(const char *db) {
    sqlite3 *h = NULL;
    sqlite3_stmt *st = NULL;
    char *out = NULL;
    const char *sql =
        "SELECT group_concat(line, char(10)) FROM (SELECT e.type || ' ' || s.qualified_name || "
        "' -> ' || t.qualified_name || ' ' || coalesce(json_extract(e.properties, '$.strategy'), "
        "'') AS line FROM edges e JOIN nodes s ON s.id = e.source_id JOIN nodes t ON t.id = "
        "e.target_id WHERE e.type IN ('CALLS', 'USAGE') ORDER BY 1)";
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READONLY, NULL) == SQLITE_OK &&
        sqlite3_prepare_v2(h, sql, -1, &st, NULL) == SQLITE_OK && sqlite3_step(st) == SQLITE_ROW) {
        const char *text = (const char *)sqlite3_column_text(st, 0);
        out = strdup(text ? text : "");
    }
    sqlite3_finalize(st);
    sqlite3_close(h);
    return out;
}

typedef struct {
    const char *rel;
    const char *text;
} rw_src_t;

static int rw_write(const char *dir, const rw_src_t *files, size_t n) {
    for (size_t i = 0; i < n; i++) {
        if (th_write_file(TH_PATH(dir, files[i].rel), files[i].text) != 0) {
            return -1;
        }
    }
    return 0;
}

/* Files that take the tree past the size from which the parallel route runs. */
static int rw_pad(const char *dir) {
    for (int i = 0; i < 60; i++) {
        char rel[64];
        char text[96];
        snprintf(rel, sizeof(rel), "lib/pad/p%02d.rb", i);
        snprintf(text, sizeof(text), "class Pad%02d\n  def pad%02d\n    1\n  end\nend\n", i, i);
        if (th_write_file(TH_PATH(dir, rel), text) != 0) {
            return -1;
        }
    }
    return 0;
}

typedef struct {
    const char *src;  /* caller, the tail of its QN */
    const char *word; /* the word */
    const char *tgt;  /* what it calls, the tail of its QN; NULL: no word call at all */
} rw_want_t;

static int rw_check(const char *db, const char *venue, const rw_want_t *want, size_t n) {
    int bad = 0;
    for (size_t i = 0; i < n; i++) {
        char any[64];
        snprintf(any, sizeof(any), "%%%s", want[i].word);
        int all = rw_count(db, "CALLS", want[i].src, any, "ruby_self_word");
        int hit =
            want[i].tgt ? rw_count(db, "CALLS", want[i].src, want[i].tgt, "ruby_self_word") : 0;
        if (all != (want[i].tgt ? 1 : 0) || hit != all) {
            printf("\n  [%s] %s: word %s: want %s, have %d word call(s), %d of them there\n", venue,
                   want[i].src, want[i].word, want[i].tgt ? want[i].tgt : "no call", all, hit);
            bad++;
        }
    }
    return bad;
}

/* Index the files on one worker and, padded, on several, and check both. */
static int rw_both_routes(const char *name, const rw_src_t *files, size_t n_files,
                          const rw_want_t *want, size_t n_want) {
    char *tmp = th_mktempdir(name);
    if (!tmp) {
        return -1;
    }
    char dir[512];
    char db[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    snprintf(db, sizeof(db), "%s/one.db", tmp);
    int bad = rw_write(dir, files, n_files) != 0 || rw_index(dir, db, "1") != 0;
    bad = bad ? bad : rw_check(db, "one worker", want, n_want);
    snprintf(db, sizeof(db), "%s/many.db", tmp);
    bad += rw_pad(dir) != 0 || rw_index(dir, db, "4") != 0;
    bad += rw_check(db, "many workers", want, n_want);
    th_cleanup(tmp);
    return bad;
}

#define RW_LEN(a) (sizeof(a) / sizeof((a)[0]))

/* ── What a word calls ───────────────────────────────────────────────── */

static const rw_src_t RW_RIGHT[] = {
    /* a class over three files, and a namesake */
    {"lib/a/one.rb", "class Ra\n  def go\n    far_off\n  end\nend\n"},
    {"lib/a/two.rb", "class Ra\n  def far_off\n    1\n  end\nend\n"
                     "class RaTwin\n  def far_off\n    2\n  end\nend\n"},
    {"lib/a/three.rb", "class Ra\n  def again\n    far_off.to_s\n  end\nend\n"},
    /* nested modules with one last name; `class Oa::Compact` does not open Oa */
    {"lib/b.rb", "module Oa\n  module Help\n    def tool\n      1\n    end\n  end\n"
                 "  class User\n    include Help\n    def go\n      tool\n    end\n  end\nend\n"
                 "module Ob\n  module Help\n    def tool\n      2\n    end\n  end\n"
                 "  class User\n    include Help\n    def go\n      tool\n    end\n  end\nend\n"
                 "module Help\n  def tool\n    3\n  end\nend\n"
                 "class Oa::Compact\n  include Help\n  def go\n    tool\n  end\nend\n"},
    /* the last include comes first, of one call the first argument; a module keeps
     * the place it has through another one; one the superclass has stays there */
    {"lib/c.rb",
     "module Ma\n  def pick\n    1\n  end\n  def only_a\n    1\n  end\nend\n"
     "module Mb\n  def pick\n    2\n  end\nend\n"
     "module Mc\n  include Ma\n  def pick\n    3\n  end\nend\n"
     "class LastWins\n  include Ma\n  include Mb\n  def go\n    pick\n  end\nend\n"
     "class FirstArg\n  include Ma, Mb\n  def go\n    pick\n  end\nend\n"
     "class Nested\n  include Mc\n  include Ma\n  def go\n    pick\n    only_a\n  end\nend\n"
     "class BaseHas\n  include Ma\n  def pick\n    4\n  end\nend\n"
     "class SubAgain < ::BaseHas\n  include Ma\n  def go\n    pick\n  end\nend\n"
     "class Side\n  extend Ma\n  def self.make\n    pick\n  end\nend\n"
     "class SideKid < Side\n  def self.make_kid\n    pick\n  end\nend\n"},
    /* names that Kernel and Object have, too */
    {"lib/d.rb", "class Kn\n  def format\n    1\n  end\n  def go\n    format\n  end\nend\n"
                 "module Fmt\n  def system\n    1\n  end\nend\n"
                 "class Kinc\n  include Fmt\n  def go\n    system\n  end\nend\n"
                 "class KnTwin\n  def format\n    2\n  end\n  def system\n    2\n  end\nend\n"},
    /* a concern whose block says nothing of the name */
    {"lib/e.rb", "class Up\n  def quiet\n    1\n  end\nend\n"
                 "module Con\n  extend ActiveSupport::Concern\n  included do\n"
                 "    attr_reader :loud\n    before_action :quiet\n  end\nend\n"
                 "class Use < Up\n  include Con\n  def go\n    quiet\n  end\nend\n"
                 "class UpTwin\n  def quiet\n    2\n  end\nend\n"},
    /* `::Name` is the one at the top level. `class Log < Log` names an outer one, and
     * the nearest is the class itself: no edge. */
    {"lib/f.rb", "class Ctl\n  def user\n    1\n  end\n  def find(x)\n    x\n  end\nend\n"
                 "module Kit\n  def tool\n    1\n  end\nend\n"
                 "module Adm\n  class Ctl < ::Ctl\n    def user\n      2\n    end\n"
                 "    def find(x)\n      x\n    end\n  end\n"
                 "  module Kit\n    def tool\n      2\n    end\n  end\n"
                 "  class Users < ::Ctl\n    include ::Kit\n    def go\n      user\n      tool\n"
                 "    end\n    def args\n      find(1)\n    end\n  end\n"
                 "  class Inner < Ctl\n    def go\n      user\n    end\n  end\nend\n"},
    {"lib/g.rb",
     "class Log\n  def fmt\n    1\n  end\nend\n"
     "module Two\n  class Log < Log\n    include Kit\n    def go\n      fmt\n      tool\n"
     "    end\n  end\nend\n"
     "class LogTwin\n  def fmt\n    2\n  end\nend\n"},
    /* what another file does to these classes leaves the word alone */
    {"lib/h.rb", "class Ord < Up\n  def go\n    quiet\n  end\nend\n"
                 "class Tested < Up\n  def go\n    quiet\n  end\nend\n"},
    {"lib/h1.rb", "module Deco\n  def other\n    1\n  end\n  Ord.include(self)\nend\n"},
    {"spec/h_spec.rb", "module Fake\n  def quiet\n    3\n  end\n  Tested.prepend self\nend\n"},
    /* a macro that mixes nothing in, and a hook that only registers the subclass */
    {"lib/i.rb", "class Seen < Up\n  def self.inherited(sub)\n    LIST << sub\n  end\n"
                 "  def self.mark(mod)\n    LIST << mod\n  end\nend\n"
                 "class Seer < Seen\n  mark Deco\n  def go\n    quiet\n  end\nend\n"},
};

static const rw_want_t RW_RIGHT_WANT[] = {
    {"one.Ra.go", "far_off", "two.Ra.far_off"},
    {"three.Ra.again", "far_off", "two.Ra.far_off"},
    {"Oa.User.go", "tool", "Oa.Help.tool"},
    {"Ob.User.go", "tool", "Ob.Help.tool"},
    {"Oa::Compact.go", "tool", "b.Help.tool"},
    {"LastWins.go", "pick", "Mb.pick"},
    {"FirstArg.go", "pick", "Ma.pick"},
    {"Nested.go", "pick", "Mc.pick"},
    {"Nested.go", "only_a", "Ma.only_a"},
    {"SubAgain.go", "pick", "BaseHas.pick"},
    {"Side.make", "pick", "Ma.pick"},
    {"SideKid.make_kid", "pick", "Ma.pick"},
    {"Kn.go", "format", "Kn.format"},
    {"Kinc.go", "system", "Fmt.system"},
    {"Use.go", "quiet", "Up.quiet"},
    {"Adm.Users.go", "user", "f.Ctl.user"},
    {"Adm.Users.go", "tool", "f.Kit.tool"},
    {"Adm.Inner.go", "user", "Adm.Ctl.user"},
    {"Two.Log.go", "fmt", NULL},
    {"Two.Log.go", "tool", NULL}, /* the unknown superclass may have Kit already */
    {"Ord.go", "quiet", "Up.quiet"},
    {"Tested.go", "quiet", "Up.quiet"},
    {"Seer.go", "quiet", "Up.quiet"},
};

TEST(ruby_word_calls_the_first_ancestor_that_has_it) {
    ASSERT_EQ(rw_both_routes("rw_right", RW_RIGHT, RW_LEN(RW_RIGHT), RW_RIGHT_WANT,
                             RW_LEN(RW_RIGHT_WANT)),
              0);
    PASS();
}

/* ── A word that proves nothing ──────────────────────────────────────── */

/* `Up` and `UpTwin` have the name; each class puts something in between that may
 * answer first and has no node, or whose place nobody knows. */
static const struct {
    const char *name;
    const char *body;
} RW_BETWEEN[] = {
    {"Attr", "  attr_reader :wa\n"},
    {"Ali", "  alias wa to_s\n"},
    {"AliM", "  alias_method :wa, :to_s\n"},
    {"Del", "  delegate :wa, to: :x\n"},
    {"Dyn", "  define_method(:wa) { 1 }\n"},
    {"List", "  %w[wa wb].each { |n| define_method(n) { 1 } }\n"},
    {"Comp", "  NAMES.each { |n| define_method(n) { 1 } }\n"},
    {"Und", "  undef wa\n"},
    {"Mac", "  setting :wa\n"},
    {"Blk", "  class_eval { def wa; 1; end }\n"},
    {"Priv", "  private def wa\n    1\n  end\n"},
    {"Cond", "  if X\n    def wa\n      1\n    end\n  end\n"},
    {"Pre", "  prepend Front\n"},
    {"Out", "  include Vendor::Thing\n"},
    {"Expr", "  include Mod.for(:x)\n"},
    {"IncIf", "  include Mod if X\n"},
    {"Lib", "  include Comparable\n"},
    {"UsesConc", "  include Conc\n"},
    {"UsesHook", "  include Hook\n"},
    {"SideHook", "  include HookToo\n"},
    /* the hook writes over the method of the class itself */
    {"HookOwn", "  def wa\n    1\n  end\n  include HookEval\n"},
    {"HookSent", "  def wa\n    1\n  end\n  include HookSend\n"},
    {"HookFront", "  def wa\n    1\n  end\n  include HookPre\n"},
    {"Extends", "  extend HookExt\n"},
    {"Sent", "  send(:define_method, :wa) { 1 }\n"},
    {"SentDo", "  send :define_method, :wa do\n    1\n  end\n"},
    {"SentList", "  %w[wa].each { |n| send(:define_method, n) { 1 } }\n"},
    {"SentAny", "  send(HOW, :wb) { 1 }\n"},
    {"Hash1", "  instance_delegate [:wa, :wb] => :@t\n"},
    {"Hash2", "  delegate %i[wa] => :@t\n"},
    {"Hash3", "  enum wa: [:wb]\n"},
    {"Hash4", "  store :cfg, accessors: [:wa]\n"},
    {"Plug", "  plugin Mod\n"},
    {"Acts", "  acts_as_mod\n"},
    {"PlugSym", "  plugin :Mod\n"},
    {"PlugStr", "  plugin \"Mod\", x: 1\n"},
    {"ActsArg", "  acts_as_mod(1)\n"},
    {"ActsSelf", "  self.acts_as_mod\n"},
    {"ActsBang", "  mod!\n"},
    /* the attr_reader after the def replaces it */
    {"Late", "  def wa\n    1\n  end\n  attr_reader :wa\n"},
};

static const rw_src_t RW_NONE[] = {
    {"lib/up.rb", "class Up\n  def wa\n    1\n  end\nend\n"
                  "class UpTwin\n  def wa\n    2\n  end\nend\n"
                  "module Mod\n  def wa\n    3\n  end\nend\n"
                  "module Front\n  def wa\n    4\n  end\nend\n"},
    {"lib/hooks.rb",
     "module Conc\n  extend ActiveSupport::Concern\n  included do\n    attr_reader :wa\n  "
     "end\nend\n"
     "module Hook\n  def self.included(base)\n    base.send(:define_method, :wa) { 1 }\n  end\n"
     "end\n"
     "module HookEval\n  def self.included(base)\n    base.class_eval do\n      def wa\n"
     "        7\n      end\n    end\n  end\nend\n"
     "module HookPre\n  def self.included(base)\n    base.prepend Front\n  end\nend\n"
     "module HookSend\n  def self.included(base)\n    base.send(:attr_reader, :wa)\n  end\nend\n"
     "module HookToo\n  class << self\n    def included(base)\n      base.include Mod\n    end\n"
     "  end\nend\n"
     "module HookExt\n  def self.extended(base)\n    base.include Mod\n  end\nend\n"
     "class Module\n  def plugin(m)\n    include m\n  end\n"
     "  def acts_as_mod\n    include Mod\n  end\n  def mod!\n    include Mod\n  end\nend\n"
     "class Heirs < Up\n  def self.inherited(sub)\n    sub.include Mod\n  end\nend\n"
     "class Heir < Heirs\n  def go\n    wa\n  end\nend\n"},
    /* another body does it, or the top level of another file */
    {"lib/outside.rb", "class Opre\n  def go\n    wa\n  end\n  def wa\n    1\n  end\nend\n"
                       "class Oinc < Up\n  def go\n    wa\n  end\nend\n"
                       "class Osnd < Up\n  def go\n    wa\n  end\nend\n"
                       "class Oeva < Up\n  def go\n    wa\n  end\nend\n"},
    {"lib/outside1.rb", "module Deco\n  def wa\n    8\n  end\n  Opre.prepend self\nend\n"
                        "module Conf\n  Osnd.send(:include, Lost)\nend\n"},
    {"lib/outside2.rb", "Oinc.include(Lost)\nOeva.class_eval do\n  def wa\n    9\n  end\nend\n"},
    {"lib/more.rb",
     /* an ancestor outside the project, or a struct with that member, comes first */
     "class Ext < Vendor::Base\n  def go\n    wa\n  end\nend\n"
     "class Str < Struct.new(:wa)\n  def go\n    wa\n  end\nend\n"
     /* the project adds to a core class: the rest of it is not listed */
     "class Array\n  include Mod\n  def go_core\n    wa\n  end\nend\n"
     /* a module's own word may be its includer's */
     "module Lone\n  def go\n    wa\n  end\nend\n"},
    /* a method in `class << self` has no node, neither as the target nor as the caller */
    {"lib/side.rb", "class SUp\n  def self.wa\n    1\n  end\nend\n"
                    "class SHid < SUp\n  class << self\n    def wa\n      2\n    end\n  end\n"
                    "  def self.make\n    wa\n  end\nend\n"
                    "class SCall < SUp\n  def self.wz\n    1\n  end\n"
                    "  class << self\n    def inner\n      wz\n    end\n  end\nend\n"
                    "class STwin\n  def self.wz\n    2\n  end\nend\n"
                    "class SPriv < SUp\n  private_class_method def self.wa\n    2\n  end\n"
                    "  def self.make\n    wa\n  end\nend\n"
                    "class SIf < SUp\n  if X\n    def self.wa\n      2\n    end\n  end\n"
                    "  def self.make\n    wa\n  end\nend\n"
                    "class SSent < SUp\n  singleton_class.send(:attr_accessor, :wa)\n"
                    "  def self.make\n    wa\n  end\nend\n"
                    "class SAttr < SUp\n  singleton_class.attr_accessor :wa\n"
                    "  def self.make\n    wa\n  end\nend\n"
                    /* mixed into itself, its hook writes over its own method */
                    "module SSelf\n  def self.included(base)\n    base.attr_reader :wa\n  end\n"
                    "  def self.wa\n    1\n  end\n  def self.make\n    wa\n  end\n"
                    "  class << self\n    include SSelf\n  end\nend\n"
                    /* the method of one object: its self is not the class */
                    "class SObj < SUp\n  NULL = new\n  def NULL.make\n    wa\n  end\nend\n"},
    /* two files define it, or mix modules in: the order they load in decides */
    {"lib/dup1.rb", "class Dup\n  include Mod\n  def go\n    wb\n    wa\n  end\n"
                    "  def wb\n    1\n  end\nend\n"},
    {"lib/dup2.rb", "class Dup\n  include Front\n  def wb\n    2\n  end\nend\n"},
    /* Px is prepended, and comes again with Py: 2.6 then puts Py before the class */
    {"lib/twice.rb", "module Px\n  def other\n    1\n  end\nend\n"
                     "module Py\n  prepend Px\n  def wm\n    1\n  end\nend\n"
                     "class Pz\n  prepend Px\n  include Py\n  def wm\n    2\n  end\n"
                     "  def go\n    wm\n  end\nend\n"},
    /* the superclass gets the module in another file, before or after its subclass did */
    {"lib/load1.rb", "module Lm\n  def wl\n    1\n  end\nend\n"
                     "class Lb\n  def wl\n    2\n  end\nend\n"
                     "class Lc < Lb\n  include Lm\n  def go\n    wl\n  end\nend\n"},
    {"lib/load2.rb", "class Lb\n  include Lm\nend\n"},
    /* a module that gets its own include in another file than its user's */
    {"lib/late1.rb",
     "module Slow\nend\nclass UsesSlow\n  include Slow\n  def go\n    wa\n  end\nend\n"},
    {"lib/late2.rb", "module Slow\n  include Mod\nend\n"},
    /* refinements */
    {"lib/refined.rb", "module Tune\n  refine Up do\n    def wa\n      5\n    end\n  end\nend\n"
                       "using Tune\nclass Fine < Up\n  def go\n    wa\n  end\nend\n"},
};

/* one constant in two packages of a repository */
static const rw_src_t RW_ROOTS[] = {
    {"gems/one/lib/shop.rb", "class Store\n  def wa\n    1\n  end\nend\nclass Shop < Store\nend\n"},
    {"gems/two/lib/shop.rb", "class Shop\n  def wc\n    1\n  end\nend\n"},
    {"gems/one/lib/use.rb", "class Cart < Shop\n  def go\n    wa\n  end\nend\n"
                            "class Plain < Store\n  def go\n    wa\n  end\nend\n"},
};

/* The same two programs one folder deep, without a lib folder, and as applications
 * below test/: a program never calls into the other, its own calls stay. */
#define RW_PROGRAM(own, other)                                                                    \
    "class Shop\n  def go\n    " own "\n    " other "\n  end\n  def " own "\n    1\n  end\nend\n" \
    "class Base\n  def below\n    1\n  end\nend\nclass Kid_" own                                  \
    " < Base\n  def go\n    below\n  end\nend\n"
static const rw_src_t RW_PROGRAMS[] = {
    {"one/shop.rb", RW_PROGRAM("wa", "wb")},
    {"two/shop.rb", RW_PROGRAM("wb", "wa")},
    {"test/app1/lib/mall.rb",
     "class Mall\n  def go\n    wc\n    wd\n  end\n  def wc\n    1\n  end\nend\n"},
    {"test/app2/lib/mall.rb",
     "class Mall\n  def go\n    wd\n    wc\n  end\n  def wd\n    1\n  end\nend\n"},
    /* two scripts of one folder, two folders without lib, and a test that adds to a
     * class of the library */
    {"examples/one.rb", "class App < Base\n  def go\n    wf\n  end\nend\n"},
    {"examples/two.rb", "class App < Base\n  def wf\n    1\n  end\nend\n"},
    {"examples/three.rb", "class Solo\n  def go\n    wi\n  end\n  def wi\n    1\n  end\nend\n"
                          "Solo.class_eval do\n  def wi\n    2\n  end\nend\n"},
    {"parts/c/app.rb", "class Part\n  def go\n    wg\n  end\nend\n"},
    {"parts/d/app.rb", "class Part\n  def wg\n    1\n  end\nend\n"},
    {"lib/acct.rb", "class Acct\n  def go\n    wh\n  end\nend\n"},
    {"spec/acct_spec.rb", "class Acct\n  def wh\n    1\n  end\nend\n"},
    /* a test that reopens a class: the library's words stay, and the test has its own */
    {"lib/bank.rb", "class Vault\n  def wj\n    1\n  end\nend\n"
                    "class Bank < Vault\n  def go\n    wj\n  end\n  def wk\n    1\n  end\nend\n"},
    {"spec/lib/bank_spec.rb", "module Extra\n  def wj\n    2\n  end\nend\n"
                              "class Bank\n  def own\n    1\n  end\n  def test\n    own\n    wk\n"
                              "  end\nend\n"},
    /* the tests of one directory run together, those in spec/lib as well */
    {"spec/support/case.rb", "class Case\n  def wl\n    1\n  end\nend\n"},
    {"spec/support/more.rb", "class Case\n  def other\n    1\n  end\nend\n"},
    {"spec/lib/use_spec.rb", "class UseSpec < Case\n  def go\n    wl\n  end\nend\n"
                             "class CaseTwin\n  def wl\n    2\n  end\nend\n"},
    {"lib/till.rb", "class Till < Vault\n  def go\n    wj\n  end\nend\n"},
    {"spec/mix_spec.rb", "class Vault\n  include Extra\nend\nclass Till\n  include Own\nend\n"
                         "module Own\n  def wj\n    3\n  end\nend\n"},
    /* below lib, `script` and `test` are names of the library, and below app `sample` */
    {"lib/fw/script/base.rb", "class Runner\n  def wm\n    1\n  end\nend\n"},
    {"lib/fw/test/more.rb", "class Runner\n  def go\n    wm\n  end\nend\n"
                            "class RunnerTwin\n  def wm\n    2\n  end\nend\n"},
    {"app/models/sample/order.rb", "class Order\n  def wn\n    1\n  end\nend\n"},
    {"app/models/sample/more.rb", "class Order\n  def go\n    wn\n  end\nend\n"
                                  "class OrderTwin\n  def wn\n    2\n  end\nend\n"},
    /* the tests of an application in a folder named app */
    {"app/desk.rb", "class Desk\n  def go\n    wo\n  end\nend\n"},
    {"app/spec/desk_spec.rb", "class Desk\n  def wo\n    1\n  end\nend\n"
                              "class DeskTwin\n  def wo\n    2\n  end\nend\n"},
    {"lib/deep/a.rb", "class Deep\n  def go\n    we\n  end\nend\n"},
    {"lib/b.rb",
     "class Deep\n  def we\n    1\n  end\nend\nclass DeepTwin\n  def we\n    2\n  end\nend\n"},
};

TEST(ruby_word_stays_in_its_program) {
    static const rw_want_t want[] = {
        {"one.shop.Shop.go", "wa", "one.shop.Shop.wa"},
        {"one.shop.Shop.go", "wb", NULL},
        {"two.shop.Shop.go", "wb", "two.shop.Shop.wb"},
        {"two.shop.Shop.go", "wa", NULL},
        {"app1.lib.mall.Mall.go", "wc", "app1.lib.mall.Mall.wc"},
        {"app1.lib.mall.Mall.go", "wd", NULL},
        {"app2.lib.mall.Mall.go", "wd", "app2.lib.mall.Mall.wd"},
        {"app2.lib.mall.Mall.go", "wc", NULL},
        /* two programs have the method: the file order would decide */
        {"one.shop.Kid_wa.go", "below", NULL},
        {"a.Deep.go", "we", "b.Deep.we"},
        {"more.Runner.go", "wm", "base.Runner.wm"},
        {"more.Order.go", "wn", "order.Order.wn"},
        {"app.desk.Desk.go", "wo", NULL},
        {"one.App.go", "wf", NULL},
        {"three.Solo.go", "wi", NULL},
        {"c.app.Part.go", "wg", NULL},
        {"lib.acct.Acct.go", "wh", NULL},
        {"lib.bank.Bank.go", "wj", "lib.bank.Vault.wj"},
        {"UseSpec.go", "wl", "case.Case.wl"},
        {"till.Till.go", "wj", NULL}, /* the module of the test may come first */
        {"bank_spec.Bank.test", "own", "bank_spec.Bank.own"},
        {"bank_spec.Bank.test", "wk", "lib.bank.Bank.wk"},
    };
    ASSERT_EQ(rw_both_routes("rw_programs", RW_PROGRAMS, RW_LEN(RW_PROGRAMS), want, RW_LEN(want)),
              0);
    PASS();
}

TEST(ruby_word_without_proof_draws_nothing) {
    static const char *const callers[] = {"Ext.go",     "Str.go",     "Array.go_core", "Lone.go",
                                          "SHid.make",  "Dup.go",     "UsesSlow.go",   "Fine.go",
                                          "SPriv.make", "SIf.make",   "SSent.make",    "SAttr.make",
                                          "SObj.make",  "SSelf.make", "Heir.go",       "Opre.go",
                                          "Oinc.go",    "Osnd.go",    "Oeva.go"};
    enum { BETWEEN = RW_LEN(RW_BETWEEN), CALLERS = RW_LEN(callers) };
    static char names[BETWEEN][32];
    rw_src_t files[RW_LEN(RW_NONE) + 1];
    rw_want_t want[BETWEEN + CALLERS + 4];
    char text[8192];
    size_t len = 0;
    for (size_t i = 0; i < BETWEEN; i++) {
        len += (size_t)snprintf(text + len, sizeof(text) - len,
                                "class %s < Up\n%s  def go\n    wa\n  end\nend\n",
                                RW_BETWEEN[i].name, RW_BETWEEN[i].body);
        ASSERT_TRUE(len < sizeof(text));
        snprintf(names[i], sizeof(names[i]), "%s.go", RW_BETWEEN[i].name);
        want[i] = (rw_want_t){names[i], "wa", NULL};
    }
    for (size_t i = 0; i < CALLERS; i++) {
        want[BETWEEN + i] = (rw_want_t){callers[i], "wa", NULL};
    }
    want[BETWEEN + CALLERS] = (rw_want_t){"Dup.go", "wb", NULL};
    want[BETWEEN + CALLERS + 1] = (rw_want_t){"%", "wz", NULL}; /* from no node at all */
    want[BETWEEN + CALLERS + 2] = (rw_want_t){"Lc.go", "wl", NULL};
    want[BETWEEN + CALLERS + 3] = (rw_want_t){"Pz.go", "wm", NULL};
    memcpy(files, RW_NONE, sizeof(RW_NONE));
    files[RW_LEN(RW_NONE)] = (rw_src_t){"lib/between.rb", text};
    ASSERT_EQ(rw_both_routes("rw_none", files, RW_LEN(files), want, RW_LEN(want)), 0);
    static const rw_want_t roots[] = {{"Cart.go", "wa", NULL}, {"Plain.go", "wa", "Store.wa"}};
    ASSERT_EQ(rw_both_routes("rw_roots", RW_ROOTS, RW_LEN(RW_ROOTS), roots, RW_LEN(roots)), 0);
    PASS();
}

/* ── Local variable or call ──────────────────────────────────────────── */

typedef struct {
    const char *name;
    const char *params;
    const char *body;
    int call; /* 1: some word of the body calls `w` */
} rw_body_t;

static const rw_body_t RW_BODIES[] = {
    {"plain", "", "w", 1},
    {"receiver", "", "w.to_s", 1},
    {"index", "", "w[0]", 1},
    {"interpolated", "", "\"#{w}\"", 1},
    {"heredoc", "", "<<~T\n      #{w}\n    T", 1},
    {"argument", "", "puts(1, w)", 1},
    {"pair", "", "{ a: w }", 1},
    {"assigned", "", "x = w", 1},
    {"never_run", "", "w = 1 if false\n    w", 0},
    {"itself", "", "w = w\n    w", 0},
    {"many", "", "a, (b, *w) = 1, 2\n    w", 0},
    {"or_assign", "", "w ||= 1\n    w", 0},
    {"op_assign", "", "w += 1\n    w", 0},
    {"parameter", "(w)", "w", 0},
    {"keyword", "(w: 1)", "w", 0},
    {"block_arg", "(&w)", "w", 0},
    {"default", "(a = w)", "a", 1},
    {"default_of_earlier", "(w, a = w)", "a", 0},
    {"rescued", "", "x\n  rescue => w\n    w", 0},
    {"looped", "", "for w in [1] do end\n    w", 0},
    {"capture", "", "/(?<w>.)/ =~ 'a'\n    w", 0},
    {"capture_right", "", "'a' =~ /(?<w>.)/\n    w", 1},
    {"block_param", "", "[1].each { |w| w }", 0},
    {"block_local", "", "[1].each { |a; w| w }", 0},
    {"block_default", "", "[1].each { |a, w = 2| w }", 0},
    {"block_destructured", "", "[1].each { |a, (b, w)| w }", 0},
    {"lambda_param", "", "->(w) { w }", 0},
    {"lambda_local", "", "->(w; b) { w }", 0},
    {"closure", "", "w = 1\n    [1].each { w }", 0},
    {"after_block", "", "[1].each { w = 1 }\n    w", 1},
    {"condition_last", "", "w if (w = 3)", 1},
    {"condition_first", "", "if (w = 3)\n      w\n    end", 0},
    {"before_assign", "", "w\n    w = 2", 1},
    {"evaluated", "", "eval('w = 1')\n    w", 1},
    {"bound", "", "binding.local_variable_set(:w, 1)\n    w", 1},
    {"asked", "", "defined?(w)", 0},
    {"symbol", "", "send(:w)", 0},
    /* 2.7+ and 3.x syntax, from the documentation */
    {"pattern_key", "(h)", "case h\n    in {w:}\n      w\n    end", 0},
    {"pattern_bind", "(h)", "case h\n    in [Integer => a, *w]\n      w\n    end", 0},
    {"pattern_as", "(h)", "case h\n    in {k: String => w}\n      w\n    end", 0},
    {"pattern_find", "(h)", "case h\n    in [*, w, *]\n      w\n    end", 0},
    {"pattern_arrow", "(h)", "h => {w:}\n    w", 0},
    {"pattern_pin", "(h)", "case h\n    in ^(w)\n      1\n    end", 1},
    {"pattern_guard", "(h)", "case h\n    in x if w\n      1\n    end", 1},
    {"short_hash", "", "{w:}", 1},
    {"short_argument", "", "puts(w:)", 1},
    {"short_local", "", "w = 1\n    puts(w:)", 0},
    /* blocks: a core iterator keeps self, any other method may not */
    {"in_each", "", "[1].each { w }", 1},
    {"in_lambda", "", "-> { w }", 1},
    {"in_eval", "", "x.instance_eval { w }", 0},
    {"in_exec", "", "x.class_exec { w }", 0},
    {"in_define", "", "define_singleton_method(:z) { w }", 0},
    {"in_class_new", "", "Class.new { w }", 0},
    {"in_dsl", "", "x.configure { w }", 0},
    /* the project has a `detect` that evaluates its block, and a Set of its own */
    {"in_own_taker", "", "x.detect { w }", 0},
    {"on_a_literal", "", "[1].detect { w }", 1},
    {"in_own_set", "", "Set.new { w }", 0},
    {"lambda_passed", "", "x.run(-> { w })", 0},
    {"proc_passed", "", "x.run(1, if: proc { w })", 0},
    {"lambda_as_block", "", "x.run(&lambda { w })", 0},
    {"lambda_kept", "", "l = -> { w }\n    l.call", 1},
    {"lambda_to_each", "", "[1].each(&->(_) { w })", 1},
    {"quoted_capture", "", "if /(?'w'x)/ =~ 'x'\n      w\n    end", 0},
    {"in_each_in_dsl", "", "x.configure { [1].each { w } }", 0},
};

TEST(ruby_word_is_a_local_where_the_parser_says_so) {
    char text[16384];
    size_t len = (size_t)snprintf(text, sizeof(text), "class Loc\n  def w\n    1\n  end\n\n");
    rw_want_t want[RW_LEN(RW_BODIES)];
    static char callers[RW_LEN(RW_BODIES)][48];
    for (size_t i = 0; i < RW_LEN(RW_BODIES); i++) {
        const rw_body_t *b = &RW_BODIES[i];
        len += (size_t)snprintf(text + len, sizeof(text) - len, "  def %s%s\n    %s\n  end\n\n",
                                b->name, b->params, b->body);
        ASSERT_TRUE(len < sizeof(text));
        snprintf(callers[i], sizeof(callers[i]), "Loc.%s", b->name);
        want[i] = (rw_want_t){callers[i], ".w", b->call ? "Loc.w" : NULL};
    }
    snprintf(text + len, sizeof(text) - len,
             "  def endless = w\nend\nclass LocTwin\n  def w\n    2\n  end\nend\n");
    const rw_src_t files[] = {{"lib/loc.rb", text},
                              {"lib/cfg.rb", "class Cfg\n  def detect(&b)\n"
                                             "    instance_eval(&b)\n  end\nend\n"
                                             "class Set\n  def w\n    3\n  end\nend\n"},
                              {"lib/it.rb", "class It\n  def it\n    1\n  end\n"
                                            "  def outside\n    it\n  end\n"
                                            "  def inside\n    [1].each { it }\n  end\n"
                                            "  def numbered\n    [1].each { _1 }\n  end\nend\n"
                                            "class ItTwin\n  def it\n    2\n  end\nend\n"}};
    ASSERT_EQ(rw_both_routes("rw_locals", files, RW_LEN(files), want, RW_LEN(want)), 0);
    /* `it` in a block without parameters is the method before 3.4 and the block's
     * parameter from there on */
    static const rw_want_t more[] = {
        {"Loc.endless", ".w", "Loc.w"}, {"It.outside", ".it", "It.it"}, {"It.inside", ".it", NULL}};
    ASSERT_EQ(rw_both_routes("rw_it", files, RW_LEN(files), more, RW_LEN(more)), 0);
    PASS();
}

/* ── One site, one edge ──────────────────────────────────────────────── */

TEST(ruby_word_that_calls_is_no_usage) {
    static const rw_src_t files[] = {
        {"lib/u.rb", "class Aaa\n  def conf\n    1\n  end\n  def solo\n    1\n  end\nend\n"
                     "class Base\n  def conf\n    2\n  end\nend\n"
                     "class Kid < Base\n  def go\n    conf\n    solo\n  end\nend\n"}};
    char *tmp = th_mktempdir("rw_usage");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    char db[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    snprintf(db, sizeof(db), "%s/one.db", tmp);
    ASSERT_EQ(rw_write(dir, files, RW_LEN(files)), 0);
    ASSERT_EQ(rw_pad(dir), 0);
    for (int many = 0; many < 2; many++) {
        ASSERT_EQ(rw_index(dir, db, many ? "4" : "1"), 0);
        ASSERT_EQ(rw_count(db, "CALLS", "Kid.go", "Base.conf", "ruby_self_word"), 1);
        ASSERT_EQ(rw_count(db, "USAGE", "Kid.go", "%conf", NULL), 0);
        /* no proof: the word stays what it was */
        ASSERT_EQ(rw_count(db, "CALLS", "Kid.go", "%solo", NULL), 0);
        ASSERT_EQ(rw_count(db, "USAGE", "Kid.go", "Aaa.solo", NULL), 1);
        snprintf(db, sizeof(db), "%s/many.db", tmp);
    }
    th_cleanup(tmp);
    PASS();
}

/* ── An update equals a full index ───────────────────────────────────── */

static const char RW_TOP[] = "class Top\n  LIMIT = 1\n  def wa\n    1\n  end\n"
                             "  def wb\n    1\n  end\nend\n";
/* the file declares Mid twice, and has the name in another class */
#define RW_MID_TWIN "class MidTwin\n  def wa\n    5\n  end\nend\nclass Mid\nend\n"
static const char RW_MID[] = "class Mid < Top\n  def other\n    wb\n  end\nend\n" RW_MID_TWIN;

typedef struct {
    const char *what;
    const char *rel;
    const char *text;
    const char *decline; /* why the update is a full index; NULL: a repair */
    const char *tgt;     /* what the `wa` of Leaf#go calls afterwards */
} rw_step_t;

/* `Leaf` has no edge to `Mid`, so a repair that follows edges would leave Leaf as it
 * is: what Mid declares, mixes in or extends, and a method that goes, make the update
 * a full one. What is inside a method, a comment or a constant does not. */
static const rw_step_t RW_STEPS[] = {
    {"a body", "lib/top.rb",
     "class Top\n  LIMIT = 1\n  def wa\n    wb\n    2\n  end\n  def wb\n    1\n  end\nend\n", NULL,
     "Top.wa"},
    {"a comment", "lib/top.rb",
     "class Top\n  # says wa\n  LIMIT = 1\n  def wa\n    wb\n  end\n  def wb\n    1\n  end\nend\n",
     NULL, "Top.wa"},
    {"a constant's value", "lib/top.rb",
     "class Top\n  LIMIT = 2\n  def wa\n    wb\n  end\n  def wb\n    1\n  end\nend\n", NULL,
     "Top.wa"},
    {"the body with the word", "lib/leaf.rb",
     "class Leaf < Mid\n  def go\n    x = 1\n    wa\n  end\nend\n", NULL, "Top.wa"},
    {"a method that evaluates a block", "lib/twin.rb",
     "class Twin\n  def wa(&b)\n    instance_eval(&b)\n  end\nend\n", "ruby_members_changed",
     "Top.wa"},
    {"another file mixes in", "lib/twin.rb",
     "class Twin\n  def wa\n    4\n  end\nend\nMid.include(Extra)\n", "added_definition_names",
     "Extra.wa"},
    {"no more", "lib/twin.rb", "class Twin\n  def wa\n    4\n  end\nend\n", "ruby_members_changed",
     "Top.wa"},
    {"an attr_reader between", "lib/mid.rb",
     "class Mid < Top\n  attr_reader :wa\n  def other\n    wb\n  end\nend\n" RW_MID_TWIN,
     "ruby_members_changed", NULL},
    {"without it", "lib/mid.rb", RW_MID, "ruby_members_changed", "Top.wa"},
    {"a module between", "lib/mid.rb",
     "class Mid < Top\n  include Extra\n  def other\n    wb\n  end\nend\n" RW_MID_TWIN,
     "ruby_members_changed", "Extra.wa"},
    {"the module loses it", "lib/extra.rb", "module Extra\n  def wc\n    3\n  end\nend\n",
     "ruby_members_changed", "Top.wa"},
    {"another superclass", "lib/mid.rb",
     "class Mid < Twin\n  def other\n    wb\n  end\nend\n" RW_MID_TWIN, "ruby_members_changed",
     "Twin.wa"},
    /* no new name for the file: another class of it has one */
    {"a method between", "lib/mid.rb",
     "class Mid < Twin\n  def other\n    wb\n  end\nend\n"
     "class MidTwin\n  def wa\n    5\n  end\nend\nclass Mid\n  def wa\n    6\n  end\nend\n",
     "ruby_members_changed", "mid.Mid.wa"},
};

TEST(ruby_word_update_equals_a_full_index) {
    static const rw_src_t files[] = {
        {"lib/top.rb", RW_TOP},
        {"lib/mid.rb", RW_MID},
        {"lib/extra.rb", "module Extra\n  def wa\n    3\n  end\n  def wc\n    3\n  end\nend\n"},
        {"lib/twin.rb", "class Twin\n  def wa\n    4\n  end\nend\n"},
        {"lib/leaf.rb", "class Leaf < Mid\n  def go\n    wa\n  end\nend\n"}};
    char *tmp = th_mktempdir("rw_update");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    char inc[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    snprintf(inc, sizeof(inc), "%s/inc.db", tmp);
    ASSERT_EQ(rw_write(dir, files, RW_LEN(files)), 0);
    ASSERT_EQ(rw_index(dir, inc, NULL), 0);
    ASSERT_EQ(rw_count(inc, "CALLS", "Leaf.go", "Top.wa", "ruby_self_word"), 1);
    for (size_t i = 0; i < RW_LEN(RW_STEPS); i++) {
        const rw_step_t *s = &RW_STEPS[i];
        char full[512];
        snprintf(full, sizeof(full), "%s/full%zu.db", tmp, i);
        ASSERT_EQ(th_write_file(TH_PATH(dir, s->rel), s->text), 0);
        cbm_pipeline_incremental_test_reset_faults();
        ASSERT_EQ(rw_index(dir, inc, NULL), 0);
        cbm_incremental_route_t route = cbm_pipeline_incremental_test_last_route();
        cbm_incremental_closure_plan_t plan = cbm_pipeline_incremental_test_last_closure_plan();
        ASSERT_EQ(rw_index(dir, full, NULL), 0);
        const rw_want_t want = {"Leaf.go", "wa", s->tgt};
        char *a = rw_state(inc);
        char *b = rw_state(full);
        bool same = a && b && strcmp(a, b) == 0;
        bool routed = s->decline ? route == CBM_INCREMENTAL_ROUTE_FORCED_FULL && plan.decline &&
                                       strcmp(plan.decline, s->decline) == 0
                                 : route == CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR;
        bool called = rw_check(inc, s->what, &want, 1) == 0;
        if (!same || !routed) {
            printf("\n  %s: route %d (%s)\n--- update\n%s\n--- full\n%s\n", s->what, (int)route,
                   plan.decline ? plan.decline : "-", a ? a : "-", b ? b : "-");
        }
        free(a);
        free(b);
        ASSERT_TRUE(same && routed && called);
    }
    /* a file goes, and a method of the class with it */
    char gone[512];
    snprintf(gone, sizeof(gone), "%s/gone.db", tmp);
    ASSERT_EQ(th_write_file(TH_PATH(dir, "lib/mid.rb"), RW_MID), 0);
    ASSERT_EQ(rw_index(dir, inc, NULL), 0);
    ASSERT_EQ(remove(TH_PATH(dir, "lib/mid.rb")), 0);
    ASSERT_EQ(rw_index(dir, inc, NULL), 0);
    ASSERT_EQ(rw_index(dir, gone, NULL), 0);
    char *a = rw_state(inc);
    char *b = rw_state(gone);
    bool same = a && b && strcmp(a, b) == 0;
    free(a);
    free(b);
    ASSERT_TRUE(same);
    ASSERT_EQ(rw_count(inc, "CALLS", "Leaf.go", "%wa", "ruby_self_word"), 0);
    th_cleanup(tmp);
    PASS();
}

/* ── What a body says ────────────────────────────────────────────────── */

TEST(ruby_body_facts_list_what_has_no_node) {
    static const struct {
        const char *body;
        const char *facts;
    } rows[] = {
        {"  def a\n  end\n", NULL},
        {"  attr_reader :a, 'b'\n  attr_writer :c\n  attr_accessor :d?\n", "d:a|d:b"},
        {"  include A, B::C\n  prepend ::D\n  extend self\n", "i:B::C|i:A|p:::D|e:?"},
        {"  include A if x\n  class << self\n    include B\n    def m\n    end\n  end\n",
         "I:A|e:B|D:m"},
        {"  alias a b\n  alias_method :c, :d\n  undef e, f\n", "d:a|d:c|d:e|d:f"},
        {"  delegate :a, :b, to: :c, prefix: true\n", "d:a|d:b|x:"},
        {"  private :a\n  private def b\n  end\n  before_save :c\n  belongs_to :d\n",
         "d:b|m:d|u:belongs_to"},
        {"  included do\n    attr_reader :a\n    has_many :b\n  end\n", "H:|g:a|g:b|U:has_many"},
        {"  def self.included(base)\n    base.extend M\n  end\n", "n:included|H:"},
        {"  def self.included(base)\n    base.include M\n  end\n", "n:included|h:|H:"},
        {"  module_function\n  def a\n  end\n", "X:"},
        {"  send(:define_method, :a) { 1 }\n  send(:attr_reader, :b)\n  send(:include, C)\n",
         "d:a|d:b|i:C"},
        {"  singleton_class.attr_reader :a\n  private_class_method def self.b\n  end\n", "D:a|D:b"},
        {"  delegate [:a, :b] => :c\n  enum d: [:e]\n  field f: { g: 1 }\n",
         "d:a|d:b|m:d|m:e|u:enum|m:f|m:g|u:field"},
        {"  plugin A\n  acts_as_b\n  included do\n    acts_as_c\n  end\n",
         "u:plugin|u:acts_as_b|H:|U:acts_as_c"},
        {"  A.include(B)\n  A::C.prepend self\n  A.extend D\n  A.class_eval do\n    def e\n"
         "    end\n  end\n  A.send(:prepend, E)\n",
         "o:iA<B|o:pA::C<self|o:eA<D|o:*A<?|o:pA<E"},
        {"  def a(&b)\n    x.instance_eval(&b)\n  end\n  def c(m)\n    extend m\n  end\n"
         "  def d\n    a.include?(1) # include B\n    to_json(include: 1)\n  end\n",
         "b:a|n:c"},
        {"  def self.included(base)\n    base.class_eval do\n      attr_reader :a\n    end\n  "
         "end\n",
         "b:included|g:a|h:|H:"},
        {"  def self.included(base)\n    base.send(:attr_reader, :a)\n    base.extend B\n  end\n",
         "n:included|g:a|h:|H:"},
        {"  included do\n    prepend A\n  end\n", "H:|w:"},
        {"  self.acts :a, 1\n  kit!\n", "m:a|u:acts|u:kit!"},
        {"  def self.inherited(sub)\n    LIST << sub\n  end\n", NULL},
        {"  def self.inherited(sub)\n    sub.include A\n  end\n", "n:inherited|y:"},
    };
    int bad = 0;
    for (size_t i = 0; i < RW_LEN(rows); i++) {
        char src[1024];
        snprintf(src, sizeof(src), "module Mm\n%send\n", rows[i].body);
        CBMFileResult *r =
            cbm_extract_file(src, (int)strlen(src), CBM_LANG_RUBY, "test", "m.rb", 0, NULL, NULL);
        ASSERT_NOT_NULL(r);
        const char *got = NULL;
        for (int d = 0; d < r->defs.count; d++) {
            const CBMDefinition *def = &r->defs.items[d];
            if (def->name && strcmp(def->name, "Mm") == 0 && def->type_facts) {
                got = def->type_facts->ruby_body;
            }
        }
        if ((got != NULL) != (rows[i].facts != NULL) || (got && strcmp(got, rows[i].facts) != 0)) {
            printf("\n  %s  want %s\n  have %s\n", rows[i].body,
                   rows[i].facts ? rows[i].facts : "(none)", got ? got : "(none)");
            bad++;
        }
        cbm_free_result(r);
    }
    ASSERT_EQ(bad, 0);
    PASS();
}

/* ── Work grows with the input ───────────────────────────────────────── */

static void rw_def(CBMLSPDef *d, CBMArena *a, const char *module, const char *cls,
                   const char *method, const char *body) {
    memset(d, 0, sizeof(*d));
    d->lang = CBM_LANG_RUBY;
    d->def_module_qn = module;
    const char *cqn = cbm_arena_sprintf(a, "%s.%s", module, cls);
    d->qualified_name = method ? cbm_arena_sprintf(a, "%s.%s", cqn, method) : cqn;
    d->short_name = method ? method : cls;
    d->label = method ? "Method" : "Class";
    d->receiver_type = method ? cqn : NULL;
    d->ruby_body = body;
}

/* One class with n modules (`deep`: a chain of n modules, each in the next) and n
 * methods that each name a method of one module. Returns the counted work. */
static uint64_t rw_growth(int n, bool deep, int *rows) {
    CBMArena a;
    cbm_arena_init(&a);
    CBMLSPDef *defs = (CBMLSPDef *)calloc((size_t)(3 * n + 1), sizeof(CBMLSPDef));
    size_t cap = (size_t)n * 64 + 256;
    char *src = (char *)malloc(cap);
    char *facts = (char *)malloc(cap);
    int count = 0;
    size_t len = (size_t)snprintf(src, cap, "class Big\n");
    size_t flen = 0;
    for (int i = 0; i < n; i++) {
        const char *module = cbm_arena_sprintf(&a, "t.m%d", i);
        const char *name = cbm_arena_sprintf(&a, "M%d", i);
        const char *inner = deep && i > 0 ? cbm_arena_sprintf(&a, "i:M%d", i - 1) : NULL;
        rw_def(&defs[count++], &a, module, name, NULL, inner);
        rw_def(&defs[count++], &a, module, name, cbm_arena_sprintf(&a, "w%d", i), NULL);
        rw_def(&defs[count++], &a, "t.big", "Big", cbm_arena_sprintf(&a, "go%d", i), NULL);
        if (!deep || i == n - 1) {
            flen += (size_t)snprintf(facts + flen, cap - flen, "%si:M%d", flen ? "|" : "", i);
        }
        /* the word of the module that is found first */
        len += (size_t)snprintf(src + len, cap - len, "  def go%d\n    w%d\n  end\n", i, n - 1);
    }
    snprintf(src + len, cap - len, "end\n");
    rw_def(&defs[count++], &a, "t.big", "Big", NULL, facts);
    CBMRubyCrossRegistry *sh = cbm_ruby_build_cross_registry(&a, defs, count);
    CBMResolvedCallArray out = {0};
    CBMCallArray words = {0};
    (void)cbm_lsp_work_take();
    if (sh) {
        cbm_run_ruby_lsp_cross_with_registry(&a, src, (int)strlen(src), "t.big", sh, NULL, NULL, 0,
                                             NULL, &out, &words);
    }
    uint64_t work = cbm_lsp_work_take();
    *rows = words.count;
    free(facts);
    free(src);
    free(defs);
    cbm_arena_destroy(&a);
    return work;
}

TEST(ruby_word_work_is_linear) {
    for (int deep = 0; deep < 2; deep++) {
        int few = 0;
        int many = 0;
        uint64_t one = rw_growth(200, deep != 0, &few);
        uint64_t two = rw_growth(800, deep != 0, &many);
        printf("    %s: work %llu at 200, %llu at 800\n", deep ? "chain" : "wide",
               (unsigned long long)one, (unsigned long long)two);
        ASSERT_EQ(few, 200);
        ASSERT_EQ(many, 800);
        ASSERT_TRUE(two <= one * 5);
    }
    PASS();
}

/* Classes that are each other's superclass: n words, each looked up in a project of n
 * classes, and the one way out of the cycle. */
TEST(ruby_word_superclass_cycle_ends) {
    uint64_t work[2] = {0};
    for (int big = 0; big < 2; big++) {
        int n = big ? 800 : 200;
        CBMArena a;
        cbm_arena_init(&a);
        CBMLSPDef *defs = (CBMLSPDef *)calloc((size_t)n + 4, sizeof(CBMLSPDef));
        size_t cap = (size_t)n * 64 + 64;
        char *src = (char *)malloc(cap);
        ASSERT_TRUE(defs && src);
        int count = 0;
        for (int i = 0; i < n; i++) {
            rw_def(&defs[count++], &a, cbm_arena_sprintf(&a, "t.k%d", i),
                   cbm_arena_sprintf(&a, "K%d", i), NULL, NULL);
        }
        rw_def(&defs[count++], &a, "t.a", "Aa", NULL, NULL);
        defs[count - 1].embedded_types = "Bb";
        rw_def(&defs[count++], &a, "t.b", "Bb", NULL, NULL);
        defs[count - 1].embedded_types = "Aa";
        rw_def(&defs[count++], &a, "t.a", "Aa", "here", NULL);
        size_t len = (size_t)snprintf(src, cap, "class Aa < Bb\n  def go\n    here\n");
        for (int i = 0; i < n; i++) {
            len += (size_t)snprintf(src + len, cap - len, "    gone%d\n", i);
        }
        snprintf(src + len, cap - len, "  end\nend\n");
        CBMRubyCrossRegistry *sh = cbm_ruby_build_cross_registry(&a, defs, count);
        ASSERT_NOT_NULL(sh);
        CBMResolvedCallArray out = {0};
        CBMCallArray words = {0};
        (void)cbm_lsp_work_take();
        cbm_run_ruby_lsp_cross_with_registry(&a, src, (int)strlen(src), "t.a", sh, NULL, NULL, 0,
                                             NULL, &out, &words);
        work[big] = cbm_lsp_work_take();
        ASSERT_EQ(words.count, 1);
        free(src);
        free(defs);
        cbm_arena_destroy(&a);
    }
    printf("    cycle: work %llu at 200, %llu at 800\n", (unsigned long long)work[0],
           (unsigned long long)work[1]);
    ASSERT_TRUE(work[1] <= work[0] * 8); /* a hash probe varies; n * n would be 16 */
    PASS();
}

/* `::Name` for a call with arguments, which the walk of every call looks up. */
TEST(ruby_top_level_constant_is_absolute) {
    char *tmp = th_mktempdir("rw_top");
    ASSERT_NOT_NULL(tmp);
    char dir[512];
    char db[512];
    snprintf(dir, sizeof(dir), "%s/repo", tmp);
    snprintf(db, sizeof(db), "%s/one.db", tmp);
    ASSERT_EQ(rw_write(dir, RW_RIGHT, RW_LEN(RW_RIGHT)), 0);
    ASSERT_EQ(rw_index(dir, db, "1"), 0);
    ASSERT_EQ(rw_count(db, "CALLS", "Adm.Users.args", "f.Ctl.find", NULL), 1);
    ASSERT_EQ(rw_count(db, "CALLS", "Adm.Users.args", "Adm.Ctl.find", NULL), 0);
    th_cleanup(tmp);
    PASS();
}

SUITE(ruby_words) {
    RUN_TEST(ruby_word_calls_the_first_ancestor_that_has_it);
    RUN_TEST(ruby_word_without_proof_draws_nothing);
    RUN_TEST(ruby_word_stays_in_its_program);
    RUN_TEST(ruby_word_is_a_local_where_the_parser_says_so);
    RUN_TEST(ruby_word_that_calls_is_no_usage);
    RUN_TEST(ruby_word_update_equals_a_full_index);
    RUN_TEST(ruby_body_facts_list_what_has_no_node);
    RUN_TEST(ruby_word_work_is_linear);
    RUN_TEST(ruby_word_superclass_cycle_ends);
    RUN_TEST(ruby_top_level_constant_is_absolute);
}
