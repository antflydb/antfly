// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Exercise libpq 18's OAUTHBEARER implementation using a local test issuer.
#include <libpq-fe.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int supplied;

static int access_token(PGauthData type, PGconn *conn, void *data) {
    if (type != PQAUTHDATA_OAUTH_BEARER_TOKEN)
        return PQdefaultAuthDataHook(type, conn, data);
    PGoauthBearerRequest *request = data;
    if (!request->openid_configuration ||
        strcmp(request->openid_configuration, "https://id.example/.well-known/openid-configuration"))
        return -1;
    request->token = getenv("ANTFLY_TEST_TOKEN");
    supplied = 1;
    return request->token ? 1 : -1;
}

int main(int argc, char **argv) {
    PQsetAuthDataHook(access_token);
    int prepared = argc > 1 && !strcmp(argv[1], "prepared");
    int transaction = argc > 1 && !strcmp(argv[1], "transaction");
    int cursor = argc > 1 && !strcmp(argv[1], "cursor");
    int discovery = argc > 1 && !strcmp(argv[1], "discovery");
    PGconn *conn = PQconnectdb((prepared || cursor || transaction) ?
        "host=127.0.0.1 dbname=default user=__antfly_oauth__ "
        "sslmode=disable gssencmode=disable connect_timeout=5" : discovery ?
        "host=127.0.0.1 dbname=default user=__antfly_oauth_sasl__ "
        "sslmode=disable gssencmode=disable connect_timeout=5 "
        "oauth_issuer=https://id.example oauth_client_id=antfly-cli require_auth=oauth" :
        "host=127.0.0.1 dbname=default user=__antfly_oauth_sasl__ "
        "sslmode=disable gssencmode=disable connect_timeout=5 "
        "oauth_issuer=https://id.example/.well-known/openid-configuration oauth_scope=openid oauth_client_id=antfly-cli require_auth=oauth");
    int ok = 0;
    if (PQstatus(conn) == CONNECTION_OK && transaction) {
        PGresult *begin = PQexec(conn, "BEGIN READ ONLY");
        ok = PQresultStatus(begin) == PGRES_COMMAND_OK &&
             PQtransactionStatus(conn) == PQTRANS_INTRANS;
        PQclear(begin);
        if (ok) {
            PGresult *rows = PQexec(conn, "SELECT _id FROM docs");
            ok = PQresultStatus(rows) == PGRES_TUPLES_OK && PQntuples(rows) == 1 &&
                 !strcmp(PQgetvalue(rows, 0, 0), "visible");
            PQclear(rows);
        }
        if (ok) {
            PGresult *commit = PQexec(conn, "COMMIT");
            ok = PQresultStatus(commit) == PGRES_COMMAND_OK &&
                 !strcmp(PQcmdStatus(commit), "COMMIT") &&
                 PQtransactionStatus(conn) == PQTRANS_IDLE;
            PQclear(commit);
        }
    } else if (PQstatus(conn) == CONNECTION_OK && cursor) {
        PGresult *declare = PQexec(conn, "DECLARE doc_cursor CURSOR WITH HOLD FOR SELECT _id FROM docs");
        ok = PQresultStatus(declare) == PGRES_COMMAND_OK;
        PQclear(declare);
        if (ok) {
            puts("ready");
            fflush(stdout);
            ok = 0;
            if (getchar() != EOF) {
                PGresult *fetch = PQexec(conn, "FETCH 1 FROM doc_cursor");
                ok = PQresultStatus(fetch) == PGRES_FATAL_ERROR;
                PQclear(fetch);
            }
        }
    } else if (PQstatus(conn) == CONNECTION_OK && prepared) {
        PGresult *plan = PQprepare(conn, "docs", "SELECT _id FROM docs", 0, NULL);
        ok = PQresultStatus(plan) == PGRES_COMMAND_OK;
        PQclear(plan);
        if (ok) {
            PGresult *first = PQexecPrepared(conn, "docs", 0, NULL, NULL, NULL, 0);
            ok = PQresultStatus(first) == PGRES_TUPLES_OK && PQntuples(first) == 1 &&
                 !strcmp(PQgetvalue(first, 0, 0), "visible");
            PQclear(first);
        }
        if (ok) {
            puts("ready");
            fflush(stdout);
            ok = 0;
            if (getchar() != EOF) {
                PGresult *next = PQexecPrepared(conn, "docs", 0, NULL, NULL, NULL, 0);
                ok = PQresultStatus(next) == PGRES_FATAL_ERROR;
                PQclear(next);
            }
        }
    } else if (PQstatus(conn) == CONNECTION_OK && supplied) {
        PGresult *result = PQexec(conn, "SELECT _id FROM docs");
        ok = PQresultStatus(result) == PGRES_TUPLES_OK && PQntuples(result) == 1 &&
             !strcmp(PQgetvalue(result, 0, 0), "visible");
        PQclear(result);
    }
    if (!ok)
        fprintf(stderr, "libpq OAuth login failed: %s\n", PQerrorMessage(conn));
    PQfinish(conn);
    return ok ? 0 : 1;
}
