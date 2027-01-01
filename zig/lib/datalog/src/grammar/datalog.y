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

// The rule language of zig/REASONING.md: Datalog with stratified negation.
// A program is a list of property directives and rules. A clause without a
// body is not in the language, because stored facts are never written here.
// NOT is the word `not`. IDENT is any other word starting in lower case,
// VARIABLE one starting in upper case or an underscore, WILDCARD a lone `_`.

%start program
%expect 0
%token IDENT VARIABLE WILDCARD STRING INTEGER FLOAT NOT
%token LPAREN RPAREN COMMA PERIOD IMPLIES EQ NE LT LE GT GE

program: /* empty */ | program clause ;
clause: directive | rule ;
directive: IMPLIES IDENT LPAREN names RPAREN PERIOD ;
names: name | names COMMA name ;
name: IDENT | STRING ;
rule: atom IMPLIES body PERIOD ;
body: literal | body COMMA literal ;
literal: atom | NOT atom | term compare term ;
// An atom spells its name out as a token so that a word at the start of a
// literal stays a shift until `(` or a comparison operator decides it.
atom: IDENT LPAREN terms RPAREN | STRING LPAREN terms RPAREN ;
terms: term | terms COMMA term ;
term: VARIABLE | WILDCARD | IDENT | STRING | INTEGER | FLOAT ;
compare: EQ | NE | LT | LE | GT | GE ;
