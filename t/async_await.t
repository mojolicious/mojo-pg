use Mojo::Base -strict;

BEGIN { $ENV{MOJO_REACTOR} = 'Mojo::Reactor::Poll' }

use Test::More;

BEGIN {
  plan skip_all => 'set TEST_ONLINE to enable this test'             unless $ENV{TEST_ONLINE};
  plan skip_all => 'Future::AsyncAwait 0.52+ required for this test' unless Mojo::Base->ASYNC;
}
use Mojo::Base -async_await;

use Mojo::IOLoop;
use Mojo::Pg;
use Mojo::Promise;

# Collect messages until the subscription is closed
async sub collect_p {
  my ($sub, $messages, $delay) = @_;
  while (defined(my $msg = await $sub->receive_p)) {
    push @$messages, $msg;
    await Mojo::Promise->timer($delay) if $delay;
  }
  return 'closed';
}

# Do not wait forever if something goes wrong
sub wait_for {
  my ($promise, @result) = @_;
  Mojo::Promise->race($promise, Mojo::Promise->timeout(5 => 'Test timeout'))
    ->then(sub { @result = @_ }, sub { @result = ("error: $_[0]") })
    ->wait;
  return $result[0];
}

# Messages can arrive at any time
sub wait_until {
  my $cb  = shift;
  my $end = time + 5;
  Mojo::Promise->timer(0.01)->wait while !$cb->() && time < $end;
}

subtest 'Queries' => sub {
  my $pg    = Mojo::Pg->new($ENV{TEST_ONLINE});
  my $query = async sub {
    my $db  = $pg->db;
    my $one = (await $db->query_p('SELECT 1 AS one'))->hash->{one};
    my $two = (await $db->query_p('SELECT ?::INT + 1 AS two', $one))->hash->{two};
    eval { await $db->query_p('does_not_exist') };
    return [$one, $two, $@];
  };
  my $result = wait_for($query->());
  is $result->[0], 1, 'right result';
  is $result->[1], 2, 'right result';
  like $result->[2], qr/does_not_exist/, 'right error';
};

subtest 'Transaction is rolled back after an exception' => sub {
  my $pg = Mojo::Pg->new($ENV{TEST_ONLINE});
  my $db = $pg->db;
  $db->query('CREATE TEMPORARY TABLE async_await_test (id INT)');
  my $insert = async sub {
    my ($id, $fail) = @_;
    my $tx = $db->begin;
    await $db->insert_p('async_await_test', {id => $id});
    die "Oops\n" if $fail;
    $tx->commit;
  };
  wait_for($insert->(1));
  is wait_for($insert->(2, 1)), "error: Oops\n", 'right error';
  is_deeply $db->select('async_await_test')->arrays->to_array, [[1]], 'right structure';
};

subtest 'Messages arriving while waiting for something else' => sub {
  my $pg = Mojo::Pg->new($ENV{TEST_ONLINE});
  my @messages;
  my $sub     = $pg->pubsub->subscribe('aatest');
  my $promise = collect_p($sub, \@messages, 0.01);
  my $send    = async sub {
    for my $i (1 .. 10) { await $pg->pubsub->notify_p(aatest => $i) }
  };
  wait_for($send->());
  wait_until(sub { @messages == 10 });
  is_deeply \@messages, [1 .. 10], 'right messages';
  $sub->close;
  is wait_for($promise), 'closed', 'subscription has been closed';
};

subtest 'Multiple subscribers' => sub {
  my $pg = Mojo::Pg->new($ENV{TEST_ONLINE});
  my (@first, @second);
  my @promises = map { collect_p($pg->pubsub->subscribe('aatest'), $_) } \@first, \@second;
  $pg->pubsub->notify(aatest => $_) for 1 .. 3;
  wait_until(sub { @first == 3 && @second == 3 });
  $pg->pubsub->unlisten('aatest');
  is wait_for($_), 'closed', 'subscription has been closed' for @promises;
  is_deeply \@first,  [1 .. 3], 'right messages';
  is_deeply \@second, [1 .. 3], 'right messages';
};

subtest 'Subscription ends with the async function' => sub {
  my $pg      = Mojo::Pg->new($ENV{TEST_ONLINE});
  my $receive = async sub {
    my $sub = $pg->pubsub->subscribe('aatest');
    return await $sub->receive_p;
  };
  my $promise = $receive->();
  $pg->pubsub->notify(aatest => 'works');
  is wait_for($promise), 'works', 'right message';
  undef $promise;
  wait_for(Mojo::Promise->timer(0));
  ok !$pg->pubsub->{chans}{aatest}, 'not subscribed anymore';
};

subtest 'Reconnect' => sub {
  my $pg = Mojo::Pg->new($ENV{TEST_ONLINE});
  my @messages;
  my $pubsub  = $pg->pubsub->reconnect_interval(0.1);
  my $promise = collect_p($pubsub->subscribe('aatest'), \@messages);
  $pubsub->notify(aatest => 'before');
  my $db = $pubsub->db;
  local $db->dbh->{Warn} = 0;
  my $reconnect = Mojo::Promise->new;
  $pubsub->once(reconnect => sub { $reconnect->resolve });
  $pg->db->query('SELECT PG_TERMINATE_BACKEND(?)', $db->pid);
  wait_for($reconnect);
  wait_for($pubsub->notify_p(aatest => 'after'));
  wait_until(sub { @messages == 2 });
  is_deeply \@messages, ['before', 'after'], 'right messages';
  $pubsub->reset;
  is wait_for($promise), 'closed', 'subscription has been closed';
};

done_testing();
