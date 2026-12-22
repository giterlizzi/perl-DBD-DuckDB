#perl -T

use strict;
use warnings;

use Test::More;
use lib 't/lib';
use DuckDBTest;

use DBD::DuckDB::Constants qw(:duckdb_types);

my $dbh = connect_ok;

ok $dbh->do('CREATE TABLE people (id INTEGER, name VARCHAR, active BOOLEAN)') == 0, 'Create table';

SCOPE: {

    my $appender = $dbh->x_duckdb_appender('people');

    for (my $i = 1; $i <= 1_000; $i++) {

        $appender->append($i,      DUCKDB_TYPE_INTEGER);
        $appender->append('Larry', DUCKDB_TYPE_VARCHAR);
        $appender->append(\1,      DUCKDB_TYPE_BOOLEAN);

        $appender->end_row or BAIL_OUT($appender->error);

    }

    for (my $i = 1_001; $i <= 2_000; $i++) {
        $appender->append_row(id => $i, name => 'Larry', active => 1);
    }

    $appender->destroy;

    my $sth = $dbh->prepare('SELECT * FROM people');
    $sth->execute;

    my $rows = $sth->fetchall_arrayref;
    is @{$rows}, 2_000;

}

SCOPE: {

    $dbh->do('CREATE TABLE numbers (n INTEGER, v VARCHAR)');

    my $appender = $dbh->x_duckdb_appender('numbers');

    ok !$appender->append('Larry', DUCKDB_TYPE_VARCHAR), '->append of a refused value fails';
    like $dbh->errstr, qr/Could not convert string 'Larry'/, 'with the reason';

    $appender->destroy;

    $appender = $dbh->x_duckdb_appender('numbers');

    ok !$appender->append_row(n => 'Larry', v => '7'), '->append_row of a refused value fails';
    like $dbh->errstr, qr/Could not convert string 'Larry'/, 'and stops at this value';

    $appender->destroy;

}

SCOPE: {

    $dbh->do('CREATE TABLE blobs (id INTEGER, data BLOB)');

    my $appender = $dbh->x_duckdb_appender('blobs');

    ok $appender->append(1,           DUCKDB_TYPE_INTEGER), '->append returns true';
    ok $appender->append("\0\1a\xff", DUCKDB_TYPE_BLOB),    '->append BLOB';
    ok $appender->end_row,  '->end_row';
    ok $appender->append(2,     DUCKDB_TYPE_INTEGER), '->append returns true';
    ok $appender->append(undef, DUCKDB_TYPE_BLOB),    '->append NULL returns true';
    ok $appender->end_row,  '->end_row';
    ok $appender->destroy,  '->destroy';

    is_deeply $dbh->selectall_arrayref('SELECT data FROM blobs ORDER BY id'), [["\0\1a\xff"], [undef]], 'BLOB values';

}

done_testing;
