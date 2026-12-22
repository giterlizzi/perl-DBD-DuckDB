#perl -T

use strict;
use warnings;

use Test::More;
use DBI ':sql_types';

my $dbh = DBI->connect('dbi:DuckDB:dbname=:memory:');

ok($dbh->do('CREATE TABLE t (id INTEGER)') == 0, '->do return 0E0 rows changed');

my $sth = $dbh->prepare('INSERT INTO t(id) VALUES(?)');

ok $sth, '->prepare INSERT statement';

$sth->execute($_) for (1 .. 1_000);

is scalar(@{$dbh->selectall_arrayref('SELECT * FROM t')}),               1_000, '->selectall_arrayref';
is $dbh->selectrow_arrayref('SELECT COUNT(id) AS total FROM t')->[0],    1_000, '->selectrow_arrayref';
is $dbh->selectrow_hashref('SELECT COUNT(id) AS total FROM t')->{total}, 1_000, '->selectrow_hashref';

SCOPE: {
    my $sth = $dbh->prepare('SELECT * FROM t');
    $sth->execute;

    is $sth->rows, 1000, '->rows';
}

SCOPE: {
    $dbh->do('CREATE TABLE r (id INTEGER PRIMARY KEY, n INTEGER)');

    my $insert = $dbh->prepare('INSERT INTO r VALUES (1, 0), (2, 0), (3, 0)');
    is $insert->execute, 3, '->execute INSERT returns the number of rows';
    is $insert->rows,    3, '->rows agrees';

    my $update = $dbh->prepare('UPDATE r SET n = 1 WHERE id > ?');
    is $update->execute(1),  2,     '->execute UPDATE returns the number of rows';
    is $update->execute(99), '0E0', '->execute UPDATE without a row returns 0E0';

    my $returning = $dbh->prepare('UPDATE r SET n = 2 WHERE id < 3 RETURNING id');
    is $returning->execute,                      2, '->execute RETURNING returns the number of rows';
    is scalar(@{$returning->fetchall_arrayref}), 2, 'and the rows can be fetched';

    is $dbh->do('DELETE FROM r'), 3, '->do DELETE returns the number of rows';
    is $dbh->prepare('SELECT * FROM r')->execute, '0E0', '->execute SELECT returns 0E0';
}

done_testing;
