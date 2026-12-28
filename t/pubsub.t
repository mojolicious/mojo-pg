use Mojo::Base -strict;

BEGIN { $ENV{MOJO_REACTOR} = 'Mojo::Reactor::Poll' }

use Test::More;

plan skip_all => 'set TEST_ONLINE to enable this test' unless $ENV{TEST_ONLINE};

use Mojo::IOLoop;
use Mojo::JSON qw(true);
use Mojo::Pg;
use Mojo::Promise;
use Mojo::Transaction::HTTP;
use POSIX ();

# Notifications arrive before "listen" has returned
package PubSubTest::Database {
  use Mojo::Base 'Mojo::Pg::Database';

  sub listen {
    my ($self, $name) = @_;
    my $first = !$self->{listen}{$name};
    $self->SUPER::listen($name);
    return $first ? $self->notify($name => 'early') : $self;
  }
}

subtest 'Notifications with event loop' => sub {
  my $pg = Mojo::Pg->new($ENV{TEST_ONLINE});
  my ($db, @all, @test);
  $pg->pubsub->on(reconnect => sub { $db = pop });
  $pg->pubsub->listen(
    pstest => sub {
      my ($pubsub, $payload) = @_;
      push @test, $payload;
      Mojo::IOLoop->next_tick(sub { $pubsub->pg->db->notify(pstest => 'stop') });
      Mojo::IOLoop->stop if $payload eq 'stop';
    }
  );
  $db->on(notification => sub { push @all, [@_[1, 3]] });
  $pg->db->notify(pstest => '♥test♥');
  Mojo::IOLoop->start;
  is_deeply \@test, ['♥test♥', 'stop'], 'right messages';
  is_deeply \@all, [['pstest', '♥test♥'], ['pstest', 'stop']], 'right notifications';
};

subtest 'JSON' => sub {
  my $pg = Mojo::Pg->new($ENV{TEST_ONLINE});
  my (@json, @raw);
  $pg->pubsub->json('pstest')->listen(
    pstest => sub {
      my ($pubsub, $payload) = @_;
      push @json, $payload;
      Mojo::IOLoop->stop if ref $payload eq 'HASH' && $payload->{msg} eq 'stop';
    }
  );
  $pg->pubsub->listen(
    pstest2 => sub {
      my ($pubsub, $payload) = @_;
      push @raw, $payload;
    }
  );
  Mojo::IOLoop->next_tick(sub {
    $pg->db->notify(pstest => 'fail');
    $pg->pubsub->notify('pstest')
      ->notify(pstest  => {msg => '♥works♥'})
      ->notify(pstest  => [1, 2, 3])
      ->notify(pstest  => true)
      ->notify(pstest2 => '♥works♥')
      ->notify(pstest  => {msg => 'stop'});
  });
  Mojo::IOLoop->start;
  is_deeply \@json, [undef, undef, {msg => '♥works♥'}, [1, 2, 3], true, {msg => 'stop'}], 'right data structures';
  is_deeply \@raw,  ['♥works♥'],                                                          'right messages';
};

subtest 'Unsubscribe' => sub {
  my $pg = Mojo::Pg->new($ENV{TEST_ONLINE});
  my $db;
  $pg->pubsub->on(reconnect => sub { $db = pop });
  my (@all, @test);
  my $first  = $pg->pubsub->listen(pstest => sub { push @test, pop });
  my $second = $pg->pubsub->listen(pstest => sub { push @test, pop });
  $db->on(notification => sub { push @all, [@_[1, 3]] });
  $pg->pubsub->notify('pstest')->notify(pstest => 'first');
  is_deeply \@test, ['', '', 'first', 'first'], 'right messages';
  is_deeply \@all, [['pstest', ''], ['pstest', 'first']], 'right notifications';
  $pg->pubsub->unlisten(pstest => $first)->notify(pstest => 'second');
  is_deeply \@test, ['', '', 'first', 'first', 'second'], 'right messages';
  is_deeply \@all, [['pstest', ''], ['pstest', 'first'], ['pstest', 'second']], 'right notifications';
  $pg->pubsub->unlisten(pstest => $second)->notify(pstest => 'third');
  is_deeply \@test, ['', '', 'first', 'first', 'second'], 'right messages';
  is_deeply \@all, [['pstest', ''], ['pstest', 'first'], ['pstest', 'second']], 'right notifications';
  @all = @test = ();
  my $third  = $pg->pubsub->listen(pstest => sub { push @test, pop });
  my $fourth = $pg->pubsub->listen(pstest => sub { push @test, pop });
  $pg->pubsub->notify(pstest => 'first');
  is_deeply \@test, ['first', 'first'], 'right messages';
  $pg->pubsub->notify(pstest => 'second');
  is_deeply \@test, ['first', 'first', 'second', 'second'], 'right messages';
  $pg->pubsub->unlisten('pstest')->notify(pstest => 'third');
  is_deeply \@test, ['first', 'first', 'second', 'second'], 'right messages';
};

subtest 'Reconnect while listening' => sub {
  my $pg = Mojo::Pg->new($ENV{TEST_ONLINE});
  my (@dbhs, @test);
  $pg->pubsub->on(reconnect => sub { push @dbhs, pop->dbh });
  $pg->pubsub->listen(pstest => sub { push @test, pop });
  ok $dbhs[0], 'database handle';
  is_deeply \@test, [], 'no messages';
  {
    local $dbhs[0]{Warn} = 0;
    $pg->pubsub->on(reconnect => sub { shift->notify(pstest => 'works'); Mojo::IOLoop->stop });
    $pg->db->query('select pg_terminate_backend(?)', $dbhs[0]{pg_pid});
    Mojo::IOLoop->start;
    ok $dbhs[1], 'database handle';
    isnt $dbhs[0], $dbhs[1], 'different database handles';
    is_deeply \@test, ['works'], 'right messages';
  };
};

subtest 'Reconnect while listening multiple retries' => sub {
  my $pg = Mojo::Pg->new($ENV{TEST_ONLINE});
  my (@dbhs, @test, @test3, @test4);
  $pg->pubsub->reconnect_interval(0.1);
  $pg->pubsub->on(reconnect => sub { push @dbhs, pop->dbh });
  $pg->pubsub->listen(pstest  => sub { push @test,  pop });
  $pg->pubsub->listen(pstest4 => sub { push @test4, pop });
  ok $dbhs[0], 'database handle';
  is_deeply \@test, [], 'no messages';
  {
    local $dbhs[0]{Warn} = 0;
    $pg->pubsub->on(
      reconnect => sub {
        shift->notify(pstest => 'works')->notify(pstest3 => 'works too')->notify(pstest4 => 'failed');
        Mojo::IOLoop->stop;
      }
    );
    my $dsn = $pg->dsn;
    $pg->pubsub->on(
      disconnect => sub {
        my $pubsub = shift;
        Mojo::IOLoop->timer(0.2 => sub { $pg->dsn($dsn) });
        $pubsub->listen(pstest3 => sub { push @test3, pop });
        $pubsub->unlisten('pstest4');
      }
    );
    $pg->db->query('SELECT PG_TERMINATE_BACKEND(?)', $dbhs[0]{pg_pid});
    $pg->dsn('dbi:Pg:badoption=1');
    Mojo::IOLoop->start;
    ok $dbhs[1], 'database handle';
    isnt $dbhs[0], $dbhs[1], 'different database handles';
    is_deeply \@test,  ['works'],     'right messages';
    is_deeply \@test3, ['works too'], 'right messages';
    is_deeply \@test4, [],            'no messages';
  };
};

subtest 'Reconnect while not listening' => sub {
  my $pg = Mojo::Pg->new($ENV{TEST_ONLINE});
  my (@dbhs, @test);
  $pg->pubsub->on(reconnect => sub { push @dbhs, pop->dbh });
  $pg->pubsub->notify(pstest => 'fail');
  ok $dbhs[0], 'database handle';
  is_deeply \@test, [], 'no messages';
  {
    local $dbhs[0]{Warn} = 0;
    $pg->pubsub->on(reconnect => sub { Mojo::IOLoop->stop });
    $pg->db->query('SELECT PG_TERMINATE_BACKEND(?)', $dbhs[0]{pg_pid});
    Mojo::IOLoop->start;
    ok $dbhs[1], 'database handle';
    isnt $dbhs[0], $dbhs[1], 'different database handles';
    $pg->pubsub->listen(pstest => sub { push @test, pop });
    $pg->pubsub->notify(pstest => 'works too');
    is_deeply \@test, ['works too'], 'right messages';
  };
};

subtest 'Reset' => sub {
  my $pg = Mojo::Pg->new($ENV{TEST_ONLINE});
  my (@dbhs, @test);
  $pg->pubsub->on(reconnect => sub { push @dbhs, pop->dbh });
  $pg->pubsub->listen(pstest => sub { push @test, pop });
  ok $dbhs[0], 'database handle';
  $pg->pubsub->notify(pstest => 'first');
  is_deeply \@test, ['first'], 'right messages';
  {
    $pg->pubsub->reset;
    $pg->pubsub->notify(pstest => 'second');
    ok $dbhs[1], 'database handle';
    isnt $dbhs[0], $dbhs[1], 'different database handles';
    is_deeply \@test, ['first'], 'right messages';
    $pg->pubsub->listen(pstest => sub { push @test, pop });
    $pg->pubsub->notify(pstest => 'third');
    ok !$dbhs[2], 'no database handle';
    is_deeply \@test, ['first', 'third'], 'right messages';
  };
};

subtest 'Call listen/unlisten immediately after notify' => sub {
  my $pg = Mojo::Pg->new($ENV{TEST_ONLINE});
  my @test;
  $pg->pubsub->listen(pstest => sub { push @test, pop });
  $pg->db->notify(pstest => 'works');
  $pg->pubsub->listen(pstest2 => sub { });
  is_deeply \@test, ['works'], 'right messages';
  $pg->db->notify(pstest => 'works too');
  $pg->pubsub->unlisten(pstest3 => sub { });
  is_deeply \@test, ['works', 'works too'], 'right messages';
};

subtest 'Notifications already received by another callback in the same tick' => sub {
  my $pg         = Mojo::Pg->new($ENV{TEST_ONLINE});
  my $disconnect = 0;
  my @test;
  $pg->pubsub->on(disconnect => sub { $disconnect++ });
  $pg->pubsub->listen(pstest => sub { push @test, pop });
  my $db = $pg->db;
  for my $i (1 .. 5) {
    $db->notify(pstest => $i);
    my $reactor = Mojo::IOLoop->singleton->reactor;
    for (1 .. 5) {
      pipe my $reader, my $writer or die "Can't create pipe: $!";
      syswrite $writer, 'x';
      $reactor->io($reader => sub { shift->remove($reader); $pg->pubsub->notify('pstest2') })->watch($reader, 1, 0);
    }
    Mojo::Promise->timer(0.1)->wait;
  }
  is $disconnect, 0, 'no disconnect events';
  is_deeply \@test, [1 .. 5], 'right messages';
};

subtest 'Unsubscribe from callback' => sub {
  my $pg = Mojo::Pg->new($ENV{TEST_ONLINE});
  my ($cb, @test);
  $cb = $pg->pubsub->listen(pstest => sub { push @test, "first: $_[1]"; $_[0]->unlisten(pstest => $cb) });
  $pg->pubsub->listen(pstest => sub { push @test, "second: $_[1]" });
  $pg->pubsub->notify(pstest => 'a')->notify(pstest => 'b');
  is_deeply \@test, ['first: a', 'second: a', 'second: b'], 'right messages';
};

subtest 'Unsubscribe others from callback' => sub {
  my $pg = Mojo::Pg->new($ENV{TEST_ONLINE});
  my ($second, @test);
  $pg->pubsub->listen(pstest => sub { push @test, 'first'; $_[0]->unlisten(pstest => $second) });
  $second = $pg->pubsub->listen(pstest => sub { push @test, 'second' });
  $pg->pubsub->listen(pstest => sub { push @test, 'third' });
  $pg->pubsub->notify('pstest');
  is_deeply \@test, ['first', 'third'], 'right subscribers';
};

subtest 'Notify from callback' => sub {
  my $pg = Mojo::Pg->new($ENV{TEST_ONLINE});
  my (@first, @second);
  $pg->pubsub->listen(pstest => sub { push @first,  $_[1]; $_[0]->notify(pstest => $_[1] + 1) if $_[1] < 3 });
  $pg->pubsub->listen(pstest => sub { push @second, $_[1] });
  $pg->pubsub->notify(pstest => 1);
  is_deeply \@first,  [1, 2, 3], 'right order';
  is_deeply \@second, [1, 2, 3], 'right order';
};

subtest 'Exception in callback' => sub {
  my $pg = Mojo::Pg->new($ENV{TEST_ONLINE});
  my (@test, @warn);
  local $SIG{__WARN__} = sub { push @warn, shift };
  $pg->pubsub->listen(pstest => sub { die "Oops: $_[1]\n" });
  $pg->pubsub->listen(pstest => sub { push @test, pop });
  $pg->pubsub->notify(pstest => 'first')->notify(pstest => 'second');
  is_deeply \@test, ['first', 'second'], 'right messages';
  is @warn, 2, 'two warnings';
  like $warn[0], qr/Subscriber for channel "pstest" failed: Oops: first/, 'right warning';
};

subtest 'Connection lost again while reconnecting' => sub {
  my $pg    = Mojo::Pg->new($ENV{TEST_ONLINE});
  my $admin = Mojo::Pg->new($ENV{TEST_ONLINE});
  my (@test, $broken);
  $pg->pubsub->reconnect_interval(0.1)->listen(pstest => sub { push @test, pop });
  $pg->on(connection => sub { pop->disconnect unless $broken++ });
  my $promise = Mojo::Promise->new;
  $pg->pubsub->on(reconnect => sub { $promise->resolve });
  my $db = $pg->pubsub->db;
  local $db->dbh->{Warn} = 0;
  $admin->db->query('SELECT PG_TERMINATE_BACKEND(?)', $db->pid);
  Mojo::Promise->race($promise, Mojo::Promise->timer(5))->wait;
  is $broken, 2, 'two connection attempts';
  $pg->pubsub->notify(pstest => 'works');
  is_deeply \@test, ['works'], 'right messages';
};

subtest 'Notifications while subscribing' => sub {
  my $pg = Mojo::Pg->new($ENV{TEST_ONLINE})->database_class('PubSubTest::Database');
  my (@test, @test2);
  $pg->pubsub->listen(pstest => sub { push @test, pop });
  is_deeply \@test, ['early'], 'right messages';

  # Subscribe to another channel while reconnecting
  my $promise = Mojo::Promise->new;
  $pg->pubsub->reconnect_interval(0.1)->on(reconnect => sub { $promise->resolve });
  my $cb;
  $cb = $pg->pubsub->listen(
    pstest => sub {
      $_[0]->unlisten(pstest => $cb)->listen(pstest2 => sub { push @test2, pop });
    }
  );
  my $db = $pg->pubsub->db;
  local $db->dbh->{Warn} = 0;
  $pg->db->query('SELECT PG_TERMINATE_BACKEND(?)', $db->pid);
  $promise->wait;
  $pg->pubsub->notify(pstest2 => 'works');
  is_deeply \@test,  ['early', 'early'], 'right messages';
  is_deeply \@test2, ['early', 'works'], 'right messages';
};

subtest 'Reset from callback while subscribing' => sub {
  Mojo::IOLoop->reset;
  my $pg = Mojo::Pg->new($ENV{TEST_ONLINE})->database_class('PubSubTest::Database');
  $pg->pubsub->listen(pstest => sub { shift->reset });
  $pg->database_class('Mojo::Pg::Database')->pubsub->on(reconnect => sub { shift->reset });
  $pg->pubsub->listen(pstest => sub { });
  is_deeply [values %{Mojo::IOLoop->singleton->reactor->{io} // {}}], [], 'no connections left behind';
};

subtest 'Lost connection without RaiseError' => sub {
  my $pg = Mojo::Pg->new($ENV{TEST_ONLINE});
  $pg->options->{RaiseError} = 0;
  my $disconnect = Mojo::Promise->new;
  $pg->pubsub->on(disconnect => sub { $disconnect->resolve('disconnect') });
  my $db = $pg->pubsub->db;
  local $db->dbh->{Warn} = 0;
  $pg->db->query('SELECT PG_TERMINATE_BACKEND(?)', $db->pid);
  my $result;
  Mojo::Promise->race($disconnect, Mojo::Promise->timer(3 => 'timeout'))->then(sub { $result = shift })->wait;
  is $result, 'disconnect', 'connection loss has been detected';
};

subtest 'Reset while reconnecting' => sub {
  my $pg = Mojo::Pg->new($ENV{TEST_ONLINE});
  my @test;
  $pg->pubsub->reconnect_interval(60)->listen(pstest => sub { });
  my $db = $pg->pubsub->db;
  local $db->dbh->{Warn} = 0;
  my $promise = Mojo::Promise->new;
  $pg->pubsub->on(disconnect => sub { $promise->resolve });
  $pg->db->query('SELECT PG_TERMINATE_BACKEND(?)', $db->pid);
  $promise->wait;
  $pg->pubsub->reset;
  $pg->pubsub->listen(pstest => sub { push @test, pop });
  $pg->db->notify(pstest => 'works');
  Mojo::Promise->timer(0.1)->wait;
  is_deeply \@test, ['works'], 'right messages';
};

subtest 'No reconnect after reset' => sub {
  my $pg         = Mojo::Pg->new($ENV{TEST_ONLINE});
  my $disconnect = 0;
  $pg->pubsub->on(disconnect => sub { $disconnect++ });
  $pg->pubsub->listen(pstest => sub { });
  $pg->pubsub->reset;
  is $disconnect, 0, 'no disconnect event';
  $pg->pubsub->listen(pstest => sub { });
  undef $pg;
  is $disconnect, 0, 'no disconnect event';
};

subtest 'Fork-safety' => sub {
  my $pg         = Mojo::Pg->new($ENV{TEST_ONLINE});
  my $disconnect = 0;
  my @test;
  $pg->pubsub->on(disconnect => sub { $disconnect++ });
  $pg->pubsub->json('pstest')->listen(pstest => sub { push @test, pop });
  my $sub = $pg->pubsub->subscribe('pstest');
  my $resumed;
  $sub->receive_p->then(sub { $resumed = shift });
  die "Can't fork: $!" unless defined(my $pid = fork);

  # Child
  unless ($pid) {
    eval {
      my @child;
      Mojo::IOLoop->reset;
      $pg->pubsub->listen(pstest => sub { push @child, pop });
      $pg->pubsub->notify(pstest => {pid => $$});
      $sub->receive_p->then(sub { push @child, shift })->wait;
      $pg->pubsub->notify(pstest => {child => \@child, test => \@test, resumed => $resumed});
    };
    POSIX::_exit(0);
  }

  # Parent
  my $end = time + 10;
  Mojo::Promise->timer(0.05)->wait while @test < 2 && time < $end;
  waitpid $pid, 0;
  is_deeply \@test, [{pid => $pid}, {child => [{pid => $pid}, undef], test => [], resumed => undef}], 'right messages';
  is_deeply $resumed, {pid => $pid}, 'right message';
  is $disconnect, 0, 'no disconnect event';
};

subtest 'Subscription' => sub {
  my $pg  = Mojo::Pg->new($ENV{TEST_ONLINE});
  my $sub = $pg->pubsub->subscribe('pstest');
  is $sub->channel, 'pstest', 'right channel';
  my @test;
  my $promise = $sub->receive_p->then(sub { push @test, shift });
  $pg->db->notify(pstest => 'first');
  $promise->wait;
  $pg->pubsub->notify(pstest => 'second')->notify(pstest => 'third');
  $sub->receive_p->then(sub { push @test, shift })->wait for 1 .. 2;
  is_deeply \@test, ['first', 'second', 'third'], 'right messages';

  $pg->pubsub->notify(pstest => 'ignored');
  $sub->close;
  $sub->close;
  $pg->pubsub->notify(pstest => 'ignored');
  $sub->receive_p->then(sub { push @test, shift })->wait;
  is_deeply \@test, ['first', 'second', 'third', undef], 'subscription is closed';
};

subtest 'Subscription (one message)' => sub {
  my $pg = Mojo::Pg->new($ENV{TEST_ONLINE});
  my $test;
  my $promise = $pg->pubsub->subscribe('pstest')->receive_p->then(sub { $test = shift });
  $pg->pubsub->notify(pstest => 'works');
  $promise->wait;
  is $test, 'works', 'right message';
  Mojo::Promise->timer(0)->wait;
  ok !$pg->pubsub->{chans}{pstest}, 'not subscribed anymore';
};

subtest 'Subscription (closed by other methods)' => sub {
  my %close = (
    destroy  => sub { undef $_[0] },
    reset    => sub { $_[0]->pubsub->reset },
    unlisten => sub { $_[0]->pubsub->unlisten('pstest') }
  );
  for my $name (sort keys %close) {
    my $pg      = Mojo::Pg->new($ENV{TEST_ONLINE});
    my $sub     = $pg->pubsub->subscribe('pstest');
    my $result  = 'pending';
    my $promise = $sub->receive_p->then(sub { $result = shift });
    $close{$name}->($pg);
    Mojo::Promise->race($promise, Mojo::Promise->timer(3))->wait;
    is $result, undef, "closed by $name";
  }
};

subtest 'Subscription (bound to transaction)' => sub {
  my $pg      = Mojo::Pg->new($ENV{TEST_ONLINE});
  my $tx      = Mojo::Transaction::HTTP->new;
  my $sub     = $pg->pubsub->subscribe(pstest => $tx);
  my $result  = 'pending';
  my $promise = $sub->receive_p->then(sub { $result = shift });
  $tx->closed;
  Mojo::Promise->race($promise, Mojo::Promise->timer(3))->wait;
  is $result, undef, 'closed by transaction';
  ok !$pg->pubsub->{chans}{pstest}, 'not subscribed anymore';

  $sub = $pg->pubsub->subscribe(pstest => $tx);
  ok !$pg->pubsub->{chans}{pstest}, 'transaction was already finished';

  $sub = $pg->pubsub->subscribe(pstest => undef);
  ok !$pg->pubsub->{chans}{pstest}, 'transaction was already destroyed';

  $tx  = Mojo::Transaction::HTTP->new;
  $sub = $pg->pubsub->subscribe(pstest => $tx);
  ok $pg->pubsub->{chans}{pstest}, 'subscribed';
  eval { die "Oops\n" };
  undef $sub;
  is $@, "Oops\n", 'exception has not been changed';
  ok !$pg->pubsub->{chans}{pstest}, 'not kept alive by transaction';
};

subtest 'Subscription (JSON)' => sub {
  my $pg  = Mojo::Pg->new($ENV{TEST_ONLINE});
  my $sub = $pg->pubsub->json('pstest')->subscribe('pstest');
  $pg->db->notify(pstest => 'not json')->notify(pstest => 'null')->notify(pstest => '{"works":"♥"}');
  my $test;
  $sub->receive_p->then(sub { $test = shift })->wait;
  is_deeply $test, {works => '♥'}, 'undefined values have been ignored';
};

subtest 'Reserved channel name' => sub {
  my $pg      = Mojo::Pg->new($ENV{TEST_ONLINE});
  my $promise = Mojo::Promise->new;
  $pg->pubsub->listen(pstest => sub { $promise->resolve(pop) });
  eval {
    $pg->pubsub->listen('*' => sub { });
  };
  like $@, qr/Channel name "\*" is reserved/, 'right error';
  eval { $pg->pubsub->subscribe('*') };
  like $@, qr/Channel name "\*" is reserved/, 'right error';
  eval { $pg->pubsub->unlisten('*') };
  like $@, qr/Channel name "\*" is reserved/, 'right error';
  $pg->db->notify(pstest => 'works');
  my $test;
  $promise->timeout(5)->then(sub { $test = shift })->catch(sub { $test = shift })->wait;
  is $test, 'works', 'still listening';
};

subtest 'Non-blocking notify' => sub {
  my $pg = Mojo::Pg->new($ENV{TEST_ONLINE});
  my (@test, @results, $fail);
  $pg->pubsub->json('pstest')->listen(pstest => sub { push @test, pop });
  my $sub = $pg->pubsub->subscribe('pstest2');
  $pg->pubsub->notify_p(pstest => {msg => '♥works♥'})
    ->then(sub { push @results, @_; $pg->pubsub->notify_p('pstest2') })
    ->then(sub { $sub->receive_p })
    ->then(sub { push @results, shift })
    ->catch(sub { $fail = shift })
    ->wait;
  ok !$fail, 'no error';
  is_deeply \@test,    [{msg => '♥works♥'}], 'right messages';
  is_deeply \@results, [''],                 'right results';
  $pg->pubsub->notify_p('x' x 100)->catch(sub { $fail = shift })->wait;
  like $fail, qr/channel name too long/, 'right error';
};

done_testing();
