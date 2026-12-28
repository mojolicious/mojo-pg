package Mojo::Pg::Subscription;
use Mojo::Base -base;

use Mojo::Promise;
use Mojo::Util   qw(scope_guard);
use Scalar::Util qw(weaken);

has 'channel';
has pubsub => undef, weak => 1;

sub DESTROY { shift->close unless ${^GLOBAL_PHASE} eq 'DESTRUCT' }

sub close {
  my $self = shift;

  return if $self->{closed}++;
  delete $self->{messages};
  $_->resolve(undef) for splice @{$self->{receivers} // []};

  # Without a connection there is nothing to unlisten from (and destroying objects should not affect other exceptions)
  local $@;
  my ($pubsub, $cb) = ($self->pubsub, $self->{cb});
  eval { $pubsub->unlisten($self->channel => $cb) } if $pubsub && $cb;
}

sub new {
  my $self = shift->SUPER::new(@_);

  # The callback is released by "unlisten" and "reset" too (but a forked process should not continue for its parent)
  $self->{pid} = $$;
  weaken(my $weak = $self);
  my $guard = scope_guard sub { $weak->close if $weak && $weak->{pid} == $$ };
  my $cb = sub { $guard && $weak && $weak->_message($_[1]) };
  weaken($self->{cb} = $cb);
  $self->pubsub->listen($self->channel => $cb);

  return $self;
}

sub receive_p {
  my $self = shift;

  my $promise = Mojo::Promise->new;
  if    ($self->{closed} || $self->{pid} != $$) { $promise->resolve(undef) }
  elsif (@{$self->{messages} // []})            { $promise->resolve(shift @{$self->{messages}}) }
  else {
    push @{$self->{receivers}}, $promise;

    # Stay subscribed for as long as somebody is waiting
    $promise->then(sub {$self});
  }

  return $promise;
}

sub _message {
  my ($self, $msg) = @_;

  # Undefined values are reserved for closed subscriptions
  return if $self->{closed} || !defined $msg;
  if   (my $promise = shift @{$self->{receivers} // []}) { $promise->resolve($msg) }
  else                                                   { push @{$self->{messages}}, $msg }
}

1;

=encoding utf8

=head1 NAME

Mojo::Pg::Subscription - Subscription

=head1 SYNOPSIS

  use Mojo::Base -strict, -signatures, -async_await;
  use Mojo::Pg;

  my $pg = Mojo::Pg->new('postgresql://postgres@/test');

  async sub news_p {
    my $sub = $pg->pubsub->subscribe('news');
    while (defined(my $msg = await $sub->receive_p)) {
      say "Received: $msg";
    }
  }

  news_p()->wait;

=head1 DESCRIPTION

L<Mojo::Pg::Subscription> is a container for messages received from a L<Mojo::Pg::PubSub> channel, to be used with
promises and C<async>/C<await>. Note that this module is B<EXPERIMENTAL> and might change without warning!

Messages that arrive while nobody is waiting for them are kept in memory until they are received, so you should always
L</"close"> subscriptions you are no longer interested in. This happens automatically when the object is destroyed, but
not while a promise returned by L</"receive_p"> is still pending.

=head1 ATTRIBUTES

L<Mojo::Pg::Subscription> implements the following attributes.

=head2 channel

  my $channel = $sub->channel;

Name of the channel.

=head2 pubsub

  my $pubsub = $sub->pubsub;

L<Mojo::Pg::PubSub> object this subscription belongs to. Note that this attribute is weakened.

=head1 METHODS

L<Mojo::Pg::Subscription> inherits all methods from L<Mojo::Base> and implements the following new ones.

=head2 close

  $sub->close;

Unsubscribe from the channel. Messages that have not been received yet are discarded, and all promises returned by
L</"receive_p"> that are still pending will be resolved with C<undef>.

=head2 new

  my $sub = Mojo::Pg::Subscription->new(pubsub => $pubsub, channel => 'foo');

Construct a new L<Mojo::Pg::Subscription> object and subscribe to the L</"channel">, usually called with
L<Mojo::Pg::PubSub/"subscribe">.

=head2 receive_p

  my $promise = $sub->receive_p;

Receive the next message, returns a L<Mojo::Promise> object that resolves with the message, or C<undef> if the
subscription has been closed with L</"close">, L<Mojo::Pg::PubSub/"unlisten"> or L<Mojo::Pg::PubSub/"reset">.

  # Receive messages until the subscription is closed
  while (defined(my $msg = await $sub->receive_p)) {
    say "Message: $msg";
  }

  # Wait for just one message
  my $msg = await $pubsub->subscribe('foo')->receive_p;

Every promise receives one message, even if you have stopped waiting for it. So if you want to use a timeout, L</"close">
the subscription afterwards, or keep using the same promise.

  # Wait for a message, but not longer than 5 seconds
  my $msg = await Mojo::Promise->race($sub->receive_p, Mojo::Promise->timer(5));
  $sub->close;

Subscriptions cannot be shared with forked processes, there the promise will always resolve with C<undef>.

Subscriptions survive reconnects, but PostgreSQL does not store notifications sent while there was no connection.
Messages without a defined value, such as invalid JSON and C<null> on channels that use L<Mojo::Pg::PubSub/"json">, are
ignored.

=head1 SEE ALSO

L<Mojo::Pg>, L<Mojolicious::Guides>, L<https://mojolicious.org>.

=cut
