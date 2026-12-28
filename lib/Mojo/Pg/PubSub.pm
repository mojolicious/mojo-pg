package Mojo::Pg::PubSub;
use Mojo::Base 'Mojo::EventEmitter';

use Carp qw(croak);
use Mojo::IOLoop;
use Mojo::JSON qw(from_json to_json);
use Mojo::Pg::Subscription;
use Scalar::Util qw(weaken);

has pg => undef, weak => 1;
has reconnect_interval => 1;

sub db {
  my $self = shift;

  $self->_fork_safety;
  return $self->{db} if $self->{db};

  my $db = $self->{db} = $self->pg->db;
  weaken $self;
  $db->on(notification => sub { $self->_dispatch(@_[1, 3]) });

  # Connections we have dropped ourselves are not interesting anymore
  $db->once(close => sub { $self->emit(disconnect => delete $self->{db}) if $self->{db} });

  for my $name (keys %{$self->{chans}}, 'mojo.pubsub') {
    my $err = eval { $db->listen($name); 1 } ? undef : $@;

    # Callbacks might have called "reset" or destroyed this object
    return $db unless $self && $self->_is_current($db);

    # Never keep a connection that is only listening to some of the channels
    next unless defined $err;
    $self->_drop;
    die $err;
  }
  $self->_stop_reconnecting;
  $self->emit(reconnect => $db);

  return $db;
}

sub DESTROY { shift->reset unless ${^GLOBAL_PHASE} eq 'DESTRUCT' }

sub json { ++$_[0]{json}{$_[1]} and return $_[0] }

sub listen {
  my ($self, $name, $cb) = @_;

  croak 'Channel name "*" is reserved' if $name eq '*';

  # Notifications can already arrive while we are subscribing
  $self->_fork_safety;
  push @{$self->{chans}{$name}}, $cb;
  return $cb if @{$self->{chans}{$name}} > 1 || ($self->{reconnecting} && !$self->{db});
  return $cb if eval { my $db = $self->db; $db->listen($name) if $self->_is_current($db); 1 };

  my $err = $@;
  $self->_forget($name, $cb);
  die $err;
}

sub new {
  my $self = shift->SUPER::new(@_);
  $self->on(disconnect => \&_disconnect);
  return $self;
}

sub notify { $_[0]->db->notify(_json(@_)) and return $_[0] }

# The shared connection has to be available for "listen" and "unlisten" at all times
sub notify_p { $_[0]->pg->db->notify_p(_json(@_)) }

sub reset {
  my $self = shift;
  $self->_stop_reconnecting;
  $self->_drop;
  delete @$self{qw(chans json)};
}

sub subscribe {
  my ($self, $name, $tx) = @_;

  my $sub = Mojo::Pg::Subscription->new(pubsub => $self, channel => $name);
  return $sub if @_ < 3;

  # The transaction might have already been destroyed, and should not keep the subscription alive
  if ($tx && !$tx->is_finished) {
    weaken(my $weak = $sub);
    $tx->on(finish => sub { $weak->close if $weak });
  }
  else { $sub->close }

  return $sub;
}

sub unlisten {
  my ($self, $name, $cb) = @_;
  croak 'Channel name "*" is reserved' if $name eq '*';
  $self->_fork_safety;
  $self->{db}->unlisten($name) if !$self->_forget($name, $cb) && $self->{db};
  return $self;
}

sub _disconnect {
  my $self = shift;
  return if $self->{reconnecting};
  weaken $self;
  $self->{reconnecting} = Mojo::IOLoop->recurring(
    $self->reconnect_interval => sub {
      eval { $self->db }
    }
  );
}

sub _dispatch {
  my ($self, @msg) = @_;

  # Callbacks can cause more notifications, but all subscribers have to see them in the same order
  push @{$self->{queue}}, \@msg;
  return if $self->{dispatching};
  local $self->{dispatching} = 1;

  while (my $next = shift @{$self->{queue}}) {
    my ($name, $payload) = @$next;
    next unless my $cbs = $self->{chans}{$name};
    $payload = eval { from_json $payload } if $self->{json}{$name};

    # Subscribers should not be affected by changes and exceptions from other subscribers
    for my $cb (my @cbs = @$cbs) {

      # Removing subscribers replaces the array
      my $current = $self->{chans}{$name} // [];
      next if $current != $cbs && !grep { $cb eq $_ } @$current;

      next if eval { $self->$cb($payload); 1 };
      Mojo::IOLoop->singleton->reactor->emit(error => qq{Subscriber for channel "$name" failed: $@});
    }
  }
}

sub _drop {
  my $self = shift;
  return unless my $db = delete $self->{db};
  $db->dbh->{private_mojo_no_reuse} = 1;
  $db->_unwatch;
}

sub _forget {
  my ($self, $name, $cb) = @_;
  my @cbs = $cb ? grep { $cb ne $_ } @{$self->{chans}{$name} // []} : ();
  return $self->{chans}{$name} = \@cbs if @cbs;
  delete $self->{chans}{$name};
  return undef;
}

sub _fork_safety {
  my $self = shift;
  return if ($self->{pid} //= $$) eq $$;

  # The connection and everybody using it still belong to the parent process
  $self->{pid} = $$;
  $self->_stop_reconnecting;
  $self->_drop;
  delete @$self{qw(chans dispatching queue)};
}

sub _is_current { ($_[0]{db} // 0) == $_[1] }

sub _json { $_[1], $_[0]{json}{$_[1]} ? to_json $_[2] : $_[2] }

sub _stop_reconnecting {
  my $self = shift;
  Mojo::IOLoop->remove($self->{reconnecting}) if $self->{reconnecting};
  delete $self->{reconnecting};
}

1;

=encoding utf8

=head1 NAME

Mojo::Pg::PubSub - Publish/Subscribe

=head1 SYNOPSIS

  use Mojo::Pg::PubSub;

  my $pubsub = Mojo::Pg::PubSub->new(pg => $pg);
  my $cb = $pubsub->listen(foo => sub ($pubsub, $payload) {
    say "Received: $payload";
  });
  $pubsub->notify(foo => 'I ♥ Mojolicious!');
  $pubsub->unlisten(foo => $cb);

=head1 DESCRIPTION

L<Mojo::Pg::PubSub> is a scalable implementation of the publish/subscribe pattern used by L<Mojo::Pg>. It is based on
PostgreSQL notifications and allows many consumers to share the same database connection, to avoid many common
scalability problems.

Note that PostgreSQL does not store notifications, so everything sent while the connection is lost will be missed. You can
use the L</"reconnect"> event to check for changes that might have happened in the meantime.

=head1 FORK-SAFETY

If a new process has been forked, the inherited database connection and all subscriptions will be dropped the first time
the child process calls L</"db">, L</"listen">, L</"notify">, L</"subscribe"> or L</"unlisten">. Channels used by the
child process need to be subscribed to again, that includes processes that have been daemonized. For pre-forking web
servers that means L</"listen"> has to be called in every worker process, and not before they have been forked.

  # Subscribe in every worker process
  Mojo::IOLoop->next_tick(sub {
    $pg->pubsub->listen(foo => sub ($pubsub, $payload) {...});
  });

=head1 EVENTS

L<Mojo::Pg::PubSub> inherits all events from L<Mojo::EventEmitter> and can emit the following new ones.

=head2 disconnect

  $pubsub->on(disconnect => sub ($pubsub, $db) {
    ...
  });

Emitted after the current database connection is lost.

=head2 reconnect

  $pubsub->on(reconnect => sub ($pubsub, $db) {
    ...
  });

Emitted after switching to a new database connection for sending and receiving notifications.

=head1 ATTRIBUTES

L<Mojo::Pg::PubSub> implements the following attributes.

=head2 pg

  my $pg  = $pubsub->pg;
  $pubsub = $pubsub->pg(Mojo::Pg->new);

L<Mojo::Pg> object this publish/subscribe container belongs to. Note that this attribute is weakened.

=head2 reconnect_interval

  my $interval = $pubsub->reconnect_interval;
  $pubsub      = $pubsub->reconnect_interval(0.1);

Amount of time in seconds to wait to reconnect after disconnecting, defaults to C<1>.

=head1 METHODS

L<Mojo::Pg::PubSub> inherits all methods from L<Mojo::EventEmitter> and implements the following new ones.

=head2 db

  my $db = $pubsub->db;

Build and cache or get cached L<Mojo::Pg::Database> connection from L</"pg">. Used to reconnect if disconnected.

  # Reconnect immediately
  $pubsub->unsubscribe('disconnect')->on(disconnect => sub ($pubsub, $db) { pubsub->db });

=head2 json

  $pubsub = $pubsub->json('foo');

Activate automatic JSON encoding and decoding with L<Mojo::JSON/"to_json"> and L<Mojo::JSON/"from_json"> for a channel.

  # Send and receive data structures
  $pubsub->json('foo')->listen(foo => sub ($pubsub, $payload) {
    say $payload->{bar};
  });
  $pubsub->notify(foo => {bar => 'I ♥ Mojolicious!'});

=head2 listen

  my $cb = $pubsub->listen(foo => sub {...});

Subscribe to a channel, there is no limit on how many subscribers a channel can have. Automatic decoding of JSON text
to Perl values can be activated with L</"json">. Note that the channel name C<*> is reserved.

  # Subscribe to the same channel twice
  $pubsub->listen(foo => sub ($pubsub, $payload) {
    say "One: $payload";
  });
  $pubsub->listen(foo => sub ($pubsub, $payload) {
    say "Two: $payload";
  });

Exceptions in callbacks do not affect other subscribers, and will be passed on to the L<Mojo::Reactor/"error"> event of
the event loop, which usually results in a warning. Notifications that arrive while a callback is running will be
delivered once all subscribers have received the current one.

=head2 new

  my $pubsub = Mojo::Pg::PubSub->new;
  my $pubsub = Mojo::Pg::PubSub->new(pg => Mojo::Pg->new);
  my $pubsub = Mojo::Pg::PubSub->new({pg => Mojo::Pg->new});

Construct a new L<Mojo::Pg::PubSub> object and subscribe to the L</"disconnect"> event with default reconnect logic.

=head2 notify

  $pubsub = $pubsub->notify('foo');
  $pubsub = $pubsub->notify(foo => 'I ♥ Mojolicious!');
  $pubsub = $pubsub->notify(foo => {bar => 'baz'});

Notify a channel. Automatic encoding of Perl values to JSON text can be activated with L</"json">.

=head2 notify_p

  my $promise = $pubsub->notify_p('foo');
  my $promise = $pubsub->notify_p(foo => 'I ♥ Mojolicious!');
  my $promise = $pubsub->notify_p(foo => {bar => 'baz'});

Same as L</"notify">, but performs all operations non-blocking and returns a L<Mojo::Promise> object. Note that this
method is B<EXPERIMENTAL> and might change without warning!

Every call uses its own database connection from L</"pg">, so you should wait for the previous call first if you are
sending many notifications, or if they have to arrive in the right order. Note that establishing a new connection is
still a blocking operation, and will throw an exception if it fails.

  # Notifications in the right order
  await $pubsub->notify_p(foo => 'first');
  await $pubsub->notify_p(foo => 'second');

=head2 reset

  $pubsub->reset;

Reset all subscriptions, JSON settings and the database connection. The L</"disconnect"> event will not be emitted, and
there will be no new connection until it is needed again.

=head2 subscribe

  my $sub = $pubsub->subscribe('foo');
  my $sub = $pubsub->subscribe(foo => $tx);

Subscribe to a channel and return a L<Mojo::Pg::Subscription> object, which can be used to receive messages with
promises. Note that this method is B<EXPERIMENTAL> and might change without warning!

  # Receive messages until the subscription is closed
  my $sub = $pubsub->subscribe('foo');
  while (defined(my $msg = await $sub->receive_p)) {
    say "Received: $msg";
  }

The subscription can also be bound to a L<Mojo::Transaction> object, and will then be closed automatically once that
transaction is finished, for example because the browser has disconnected. These examples require Mojolicious 9.57+.

  # Forward messages to a WebSocket until the connection is closed
  my $ws  = $c->accept;
  my $sub = $c->pg->pubsub->subscribe(foo => $ws);
  while (defined(my $msg = await $sub->receive_p)) { await $ws->send_p($msg) }

  # Forward messages as Server-Sent Events until the connection is closed
  my $sub = $c->pg->pubsub->subscribe(foo => $c->tx);
  while (defined(my $msg = await $sub->receive_p)) { await $c->write_sse_p({text => $msg}) }

=head2 unlisten

  $pubsub = $pubsub->unlisten('foo');
  $pubsub = $pubsub->unlisten(foo => $cb);

Unsubscribe from a channel.

=head1 SEE ALSO

L<Mojo::Pg>, L<Mojolicious::Guides>, L<https://mojolicious.org>.

=cut
