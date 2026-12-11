#!/bin/make -f


PROXYSQL_PATH := $(shell while [ ! -f ./src/proxysql_global.cpp ]; do cd ..; done; pwd)

include $(PROXYSQL_PATH)/include/makefiles_vars.mk
include $(PROXYSQL_PATH)/include/makefiles_paths.mk

IDIRS :=	-I$(PROXYSQL_IDIR) \
			-I$(JEMALLOC_IDIR) \
			-I$(MARIADB_IDIR) \
			-I$(LIBCONFIG_IDIR) \
			-I$(LIBDAEMON_IDIR) \
			-I$(RE2_IDIR) \
			-I$(PCRE_IDIR) \
			-I$(CLICKHOUSE_CPP_IDIR) \
			-I$(MICROHTTPD_IDIR) \
			-I$(LIBHTTPSERVER_IDIR) \
			-I$(LIBINJECTION_IDIR) \
			-I$(CURL_IDIR) \
			-I$(EV_IDIR) \
			-I$(PROMETHEUS_IDIR) \
			-I$(LIBUSUAL_IDIR) \
			-I$(LIBSCRAM_IDIR) \
			-I$(SQLITE3_IDIR) \
			-I$(POSTGRESQL_IDIR) \
			-I$(JSON_IDIR) \
			-I$(SSL_IDIR) \
			-I$(ZSTD_IDIR) \
			-I$(PARSERSQL_IDIR) \

ifeq ($(UNAME_S),Linux)
	IDIRS += -I$(COREDUMPER_IDIR)
endif
ifeq ($(UNAME_S),Darwin)
	IDIRS += -I/usr/local/include -I/opt/homebrew/include
	LDIRS += -L/usr/local/lib -L/opt/homebrew/lib
endif

LDIRS :=	-L$(JEMALLOC_LDIR) \
			-L$(RE2_LDIR) \
			-L$(LIBINJECTION_LDIR) \
			-L$(PROMETHEUS_LDIR) \
			-L$(PARSERSQL_LDIR) \

#LIBS := -rdynamic -Wl,-Bstatic -ljemalloc_pic -lre2 -Wl,-Bdynamic -ldl -lpthread -lm -lz -lrt $(EXTRALINK)
#LIBS := -Wl,--export-dynamic -Wl,-Bstatic -ljemalloc_pic -lre2 -Wl,-Bdynamic -ldl -lpthread -lm -lz -lrt $(EXTRALINK)

ODIR := obj
OBJECT_BUILD_VARIANT_FILE := $(ODIR)/.polardb-build-variant
ACTIVE_BUILD_VARIANT_FILE := .polardb-active-variant

PSQLCH :=
ifeq ($(PROXYSQLCLICKHOUSE),1)
	PSQLCH := -DPROXYSQLCLICKHOUSE
endif

PSQLPOLAR :=
ifeq ($(POLARDB_PROXY),1)
	PSQLPOLAR := -DPOLARDB_PROXY
endif
ifeq ($(POLARDB_DEBUG),1)
	PSQLPOLAR += -DPOLARDB_DEBUG=1
endif
ifeq ($(POLARDB_PROFILE),1)
	PSQLPOLAR += -DPOLARDB_PROFILE=1
endif
ifeq ($(POLARDB_PERF_DEBUG),1)
	PSQLPOLAR += -DPOLARDB_PERF_DEBUG=1
endif

PSQL40 :=
ifeq ($(PROXYSQL40),1)
	PSQL40 := -DPROXYSQL40
endif

PSQL31 :=
ifeq ($(PROXYSQL31),1)
	PSQL31 := -DPROXYSQL31
endif

PSQLFFTO :=
ifeq ($(PROXYSQLFFTO),1)
	PSQLFFTO := -DPROXYSQLFFTO
endif

PSQLTSDB :=
ifeq ($(PROXYSQLTSDB),1)
	PSQLTSDB := -DPROXYSQLTSDB
endif

# 'libhttpserver': Add 'ENABLE_EPOLL' by default for all platforms except
# for 'Darwin'. This is required when compiling 'libhttpserver' for avoiding
# internal use of 'SELECT' in favor of 'EPOLL'. See #3591.
ENABLE_EPOLL := -DENABLE_EPOLL
ifeq ($(UNAME_S),Darwin)
	ENABLE_EPOLL :=
endif


MYCFLAGS := $(IDIRS) $(OPTZ) $(DEBUG) -Wall -DGITVERSION=\"$(GIT_VERSION)\" $(NOJEM) $(WGCOV) $(WASAN) $(POLARDB_OPT_CFLAGS)
MYCXXFLAGS := $(STDCPP) $(MYCFLAGS) $(PSQLCH) $(PSQLPOLAR) $(PSQL40) $(PSQL31) $(PSQLFFTO) $(PSQLTSDB) $(ENABLE_EPOLL)

default: libproxysql.a
.PHONY: default

_OBJ_CXX := ProxySQL_GloVars.oo network.oo debug.oo configfile.oo Query_Cache.oo SpookyV2.oo MySQL_Authentication.oo MySQL_Passthrough_Auth_Cache.oo gen_utils.oo sqlite3db.oo mysql_connection.oo MySQL_HostGroups_Manager.oo mysql_data_stream.oo MySQL_Thread.oo MySQL_Session.oo MySQL_Protocol.oo mysql_backend.oo Query_Processor.oo MySQL_Query_Processor.oo PgSQL_Query_Processor.oo  ProxySQL_Admin.oo ProxySQL_Config.oo ProxySQL_Restapi.oo MySQL_Monitor.oo MySQL_Logger.oo log_utils.oo thread.oo MySQL_PreparedStatement.oo ProxySQL_Cluster.oo ClickHouse_Authentication.oo ClickHouse_Server.oo ProxySQL_Statistics.oo Chart_bundle_js.oo ProxySQL_HTTP_Server.oo ProxySQL_RESTAPI_Server.oo font-awesome.min.css.oo main-bundle.min.css.oo MySQL_Variables.oo c_tokenizer.oo proxysql_utils.oo proxysql_coredump.oo proxysql_sslkeylog.oo \
	sha256crypt.oo \
	ProxySQL_PluginManager.oo \
	BaseSrvList.oo BaseHGC.oo Base_HostGroups_Manager.oo \
	QP_rule_text.oo QP_query_digest_stats.oo \
	GTID_Server_Data.oo MyHGC.oo MySrvConnList.oo MySrvC.oo \
	MySQL_encode.oo MySQL_ResultSet.oo \
	ProxySQL_Admin_Tests.oo ProxySQL_Admin_Tests2.oo ProxySQL_Admin_Scheduler.oo ProxySQL_Admin_Disk_Upgrade.oo ProxySQL_Admin_Stats.oo \
	Admin_Handler.oo Admin_FlushVariables.oo Admin_Bootstrap.oo \
	Base_Session.oo Base_Thread.oo \
	proxysql_gtid.oo \
	proxy_protocol_info.oo \
	proxysql_find_charset.oo ProxySQL_Poll.oo \
	PgSQL_Protocol.oo PgSQL_Thread.oo PgSQL_Data_Stream.oo PgSQL_Session.oo PgSQL_Variables.oo PgSQL_HostGroups_Manager.oo PgSQL_Connection.oo PgSQL_Backend.oo PgSQL_Logger.oo PgSQL_Authentication.oo PgSQL_Error_Helper.oo \
	MySQL_Query_Cache.oo PgSQL_Query_Cache.oo PgSQL_Monitor.oo PgSQL_PolarDB_Protocol.oo PgSQL_PolarDB_Topology.oo PgSQL_PolarDB_Flow.oo PgSQL_PolarDB_Consistency.oo PgSQL_PolarDB_Wrap.oo PgSQL_PolarDB_Notices.oo PgSQL_PolarDB_Failure.oo PgSQL_PolarDB_Split.oo PgSQL_PolarDB_ReaderPool.oo PgSQL_PolarDB_ReaderPool_Connections.oo PgSQL_PolarDB_ReaderPool_Warmup.oo PgSQL_PolarDB_ReaderPool_Worker.oo PgSQL_PolarDB_Stubs.oo DNS_Cache.oo \
	MySQL_Set_Stmt_Parser.oo PgSQL_Set_Stmt_Parser.oo \
	PgSQL_Variables_Validator.oo PgSQL_ExplicitTxnStateMgr.oo \
	PgSQL_PreparedStatement.oo PgSQL_Extended_Query_Message.oo \
	pgsql_tokenizer.oo \
	MonitorHealthDecision.oo \
	ServerSelection.oo \
	TransactionState.oo \
	HostgroupRouting.oo \
	PgSQLCommandComplete.oo \
	PgSQLErrorFields.oo \
	MySQLProtocolUtils.oo \
	PgSQLErrorClassifier.oo \
	PgSQLMonitorDecision.oo \
	MySQLErrorClassifier.oo \
	BackendSyncDecision.oo \
	Query_Processor_ParserSQL.oo \
	proxy_sqlite3_symbols.oo

# TSDB object files
ifeq ($(PROXYSQLTSDB),1)
_OBJ_CXX += TSDB_Dashboard_html.oo
endif

# FFTO object files
ifeq ($(PROXYSQLFFTO),1)
_OBJ_CXX += MySQLFFTO.oo PgSQLFFTO.oo
endif

OBJ_CXX := $(patsubst %,$(ODIR)/%,$(_OBJ_CXX))
HEADERS := ../include/*.h ../include/*.hpp

%.ko: %.cpp $(HEADERS)
	$(CXX) -fPIC -c -o $@ $< $(MYCXXFLAGS) $(CXXFLAGS)

$(ODIR)/proxy_sqlite3_symbols.oo: proxy_sqlite3_symbols.cpp $(HEADERS) $(OBJECT_BUILD_VARIANT_FILE)
	$(CXX) -fPIC -c -o $@ $< $(MYCXXFLAGS) $(CXXFLAGS) -DSQLITE_CORE -DSQLITE_VEC_STATIC

$(ODIR)/%.oo: %.cpp $(HEADERS) $(OBJECT_BUILD_VARIANT_FILE)
	$(CXX) -fPIC -c -o $@ $< $(MYCXXFLAGS) $(CXXFLAGS)

libproxysql.a: $(ACTIVE_BUILD_VARIANT_FILE) $(ODIR) $(OBJ) $(OBJ_CXX) $(SQLITE3_LDIR)/sqlite3.o
	$(POLARDB_OPT_AR) rcs $@ $(OBJ) $(OBJ_CXX) $(SQLITE3_LDIR)/sqlite3.o

$(ODIR):
	mkdir -p $(ODIR)

.PHONY: FORCE_POLARDB_BUILD_VARIANT
FORCE_POLARDB_BUILD_VARIANT:

# Recompile objects when their PolarDB build variant changes, even though their
# filenames do not. The write is skipped when the variant is unchanged,
# preserving normal incremental builds.
$(OBJECT_BUILD_VARIANT_FILE): FORCE_POLARDB_BUILD_VARIANT | $(ODIR)
	@if test "$$(cat "$@" 2>/dev/null)" != "$(POLARDB_BUILD_VARIANT)"; then \
		printf '%s\n' "$(POLARDB_BUILD_VARIANT)" > "$@.tmp"; \
		mv -f "$@.tmp" "$@"; \
	fi

# libproxysql.a has a shared pathname. Remove it only when its active variant
# changes so switching back to older objects cannot reuse the wrong archive.
$(ACTIVE_BUILD_VARIANT_FILE): FORCE_POLARDB_BUILD_VARIANT
	@if test "$$(cat "$@" 2>/dev/null)" != "$(POLARDB_BUILD_VARIANT)"; then \
		rm -f libproxysql.a; \
		printf '%s\n' "$(POLARDB_BUILD_VARIANT)" > "$@.tmp"; \
		mv -f "$@.tmp" "$@"; \
	fi

#all: $(EXECUTABLE)


clean:
	rm -rf *.pid obj *.ko *.so *~ core libproxysql.a $(ACTIVE_BUILD_VARIANT_FILE) \
		MySQL_Lexer.yy.c MySQL_Parser.output MySQL_Parser.tab.c MySQL_Parser.tab.h


## self note
# ../deps/protobuf/protobuf/src/protoc -I=. --cpp_out=. ./mysql_logger.proto
# mv mysql_logger.pb.cc mysql_logger.pb.cpp
