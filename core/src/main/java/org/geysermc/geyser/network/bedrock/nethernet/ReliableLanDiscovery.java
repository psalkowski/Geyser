/*
 * Copyright (c) 2026 GeyserMC. http://geysermc.org
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
 * THE SOFTWARE.
 *
 * @author GeyserMC
 * @link https://github.com/GeyserMC/Geyser
 */

package org.geysermc.geyser.network.bedrock.nethernet;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.socket.DatagramPacket;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.cloudburstmc.netty.channel.nethernet.NetherNetConstants;
import org.cloudburstmc.netty.channel.nethernet.signaling.NetherNetDiscovery;
import org.cloudburstmc.netty.channel.nethernet.signaling.NetherNetDiscoverySignaling;
import org.cloudburstmc.netty.channel.nethernet.signaling.NetherNetSignaling.SignalHandler;

import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

final class ReliableLanDiscovery extends NetherNetDiscovery {
    static final int ID_MESSAGE = 0x02;
    static final int ID_RELIABLE_MESSAGE = 0x03;
    static final int ID_ACKNOWLEDGEMENT = 0x04;
    static final long HEADER_MARKER = 1;
    static final long[] RESEND_GAPS_MILLIS = {105, 200, 400, 500, 500, 500, 500};
    static final long GIVE_UP_AFTER_LAST_SEND_MILLIS = 500;
    static final long NO_ANSWER_WARNING_MILLIS = 5000;
    static final int MAX_JOINS = 256;
    static final int MAX_RECEIVED_PER_JOIN = 64;
    static final int MAX_PENDING_PER_JOIN = 16;
    static final int MAX_EARLY_SIGNALS = 64;
    static final int MAX_REFUSED = 256;

    private static final int PACKET_ID_BYTES = 2;
    private static final int RELIABLE_HEADER_BYTES = 2 + 8 + 8 + 8 + 8 + 8 + 2;
    private static final int MESSAGE_HEADER_BYTES = 2 + 8 + 8 + 8 + 4;
    private static final int INNER_LENGTH_FIELD_BYTES = 2;
    private static final int MAX_DECLARED_SIGNAL_LENGTH = 1140;
    private static final long JOIN_IDLE_NANOS = TimeUnit.SECONDS.toNanos(60);
    private static final long SHORT_MEMORY_NANOS = TimeUnit.SECONDS.toNanos(10);

    private final long networkId;
    private final long stream = new SecureRandom().nextLong();
    private final Consumer<String> info;
    private final Consumer<String> warning;
    private final Consumer<String> debug;
    private final LongSupplier nanoClock;
    private final Map<JoinKey, Join> joins = new HashMap<>();
    private final Map<JoinKey, List<EarlySignal>> early = new HashMap<>();
    private final Map<Long, PendingSend> pending = new HashMap<>();
    private final Map<JoinKey, Long> refused = new HashMap<>();
    private final Set<Integer> reportedUnknownIds = new HashSet<>();
    private int earlyCount;
    private boolean saturationReported;
    private long lastSaturationReport;
    private long nextSequence = 1;
    private volatile @Nullable Channel channel;
    private volatile @Nullable ChannelHandlerContext context;

    ReliableLanDiscovery(long networkId, Consumer<String> info, Consumer<String> warning, Consumer<String> debug,
                         LongSupplier nanoClock) {
        super(networkId);
        this.networkId = networkId;
        this.info = info;
        this.warning = warning;
        this.debug = debug;
        this.nanoClock = nanoClock;
    }

    static void install(NetherNetDiscoverySignaling signaling, long networkId, Consumer<String> info,
                        Consumer<String> warning, Consumer<String> debug) throws ReflectiveOperationException {
        Field discovery = NetherNetDiscoverySignaling.class.getDeclaredField("discovery");
        discovery.setAccessible(true);
        discovery.set(signaling, new ReliableLanDiscovery(networkId, info, warning, debug, System::nanoTime));
    }

    @Override
    public void handlerAdded(ChannelHandlerContext ctx) throws Exception {
        this.channel = ctx.channel();
        this.context = ctx;
        super.handlerAdded(ctx);
    }

    @Override
    public void registerSignalHandler(String connectionId, SignalHandler handler) {
        super.registerSignalHandler(connectionId, handler);
        setConnectionOpen(connectionId, true);
    }

    @Override
    public void unregisterSignalHandler(String connectionId) {
        super.unregisterSignalHandler(connectionId);
        setConnectionOpen(connectionId, false);
    }

    private void setConnectionOpen(String connectionId, boolean open) {
        Channel channel = this.channel;
        if (channel == null || channel.eventLoop().inEventLoop()) {
            markJoins(connectionId, open);
            return;
        }
        try {
            channel.eventLoop().execute(() -> markJoins(connectionId, open));
        } catch (RejectedExecutionException shuttingDown) {
            debug.accept("Dropped a LAN connection state change as discovery is shutting down");
        }
    }

    private void markJoins(String connectionId, boolean open) {
        for (Join join : joins.values()) {
            if (join.key.connectionId().equals(connectionId)) {
                join.closed = !open;
            }
        }
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, DatagramPacket packet) throws Exception {
        ByteBuf plaintext = decrypt(packet.content().duplicate());
        if (plaintext == null) {
            super.channelRead0(ctx, packet);
            return;
        }
        try {
            if (plaintext.readableBytes() < PACKET_ID_BYTES) {
                super.channelRead0(ctx, packet);
                return;
            }
            int packetId = plaintext.getUnsignedShortLE(plaintext.readerIndex());
            switch (packetId) {
                case ID_RELIABLE_MESSAGE -> onReliableMessage(plaintext, packet);
                case ID_ACKNOWLEDGEMENT -> onAcknowledgement(plaintext);
                case ID_MESSAGE -> {
                    onPlainMessage(plaintext, packet.sender());
                    super.channelRead0(ctx, packet);
                }
                default -> {
                    reportIfUnknown(packetId, packet.sender());
                    super.channelRead0(ctx, packet);
                }
            }
        } finally {
            plaintext.release();
        }
    }

    @Override
    public void sendSignal(InetSocketAddress recipient, long targetNetworkId, String data) {
        Channel channel = this.channel;
        if (channel == null || channel.eventLoop().inEventLoop()) {
            sendOnLoop(recipient, targetNetworkId, data);
            return;
        }
        try {
            channel.eventLoop().execute(() -> sendOnLoop(recipient, targetNetworkId, data));
        } catch (RejectedExecutionException shuttingDown) {
            debug.accept("Dropped a LAN signal to " + recipient + " as discovery is shutting down");
        }
    }

    private void sendOnLoop(InetSocketAddress recipient, long targetNetworkId, String data) {
        NetherNetConstants.Signal signal = NetherNetConstants.parseSignal(data);
        Join join = signal == null ? null : joins.get(new JoinKey(targetNetworkId, signal.connectionId()));
        if (join == null || !join.reliable) {
            if (join != null) {
                join.answered = true;
            }
            super.sendSignal(recipient, targetNetworkId, data);
            return;
        }
        join.answered = true;
        join.lastActivity = nanoClock.getAsLong();
        long sequence = nextSequence++;
        byte[] packet = encrypt(reliableMessage(targetNetworkId, sequence, data));
        if (join.pendingSequences.size() >= MAX_PENDING_PER_JOIN) {
            warning.accept("LAN join from " + describe(join) + ": too many signals awaiting acknowledgement, sending one without retries");
            send(packet, join.address);
            return;
        }
        pending.put(sequence, new PendingSend(join, packet));
        join.pendingSequences.add(sequence);
        transmit(sequence);
    }

    private void transmit(long sequence) {
        PendingSend send = pending.get(sequence);
        if (send == null) {
            return;
        }
        send(send.packet, send.join.address);
        int sends = ++send.sends;
        Channel channel = this.channel;
        if (channel == null) {
            return;
        }
        if (sends <= RESEND_GAPS_MILLIS.length) {
            channel.eventLoop().schedule(() -> transmit(sequence), RESEND_GAPS_MILLIS[sends - 1], TimeUnit.MILLISECONDS);
            return;
        }
        channel.eventLoop().schedule(() -> giveUp(sequence), GIVE_UP_AFTER_LAST_SEND_MILLIS, TimeUnit.MILLISECONDS);
    }

    private void giveUp(long sequence) {
        PendingSend send = pending.remove(sequence);
        if (send == null) {
            return;
        }
        send.join.pendingSequences.remove(sequence);
        warning.accept("LAN join from " + describe(send.join) + ": the console never acknowledged our answer after " + send.sends + " sends");
    }

    private void onReliableMessage(ByteBuf plaintext, DatagramPacket packet) throws Exception {
        ReliableMessage message = ReliableMessage.parse(plaintext, networkId);
        if (message == null) {
            debug.accept("Dropped a malformed or misaddressed LAN packet type " + ID_RELIABLE_MESSAGE + " from " + packet.sender());
            return;
        }
        expireOldEntries();
        JoinKey key = new JoinKey(message.sender(), message.signal().connectionId());
        Join join = joins.get(key);
        boolean offer = NetherNetConstants.RTC_NEGOTIATION_CONNECT_REQUEST.equals(message.signal().type());
        MessageId offerId = new MessageId(message.stream(), message.sequence());
        boolean reopens = join != null && join.closed && !join.received.contains(offerId);
        if (offer && (join == null || reopens)) {
            acceptOffer(key, message, packet);
            return;
        }
        if (join == null) {
            keepEarly(key, message, packet);
            return;
        }
        MessageId id = new MessageId(message.stream(), message.sequence());
        if (join.received.contains(id)) {
            acknowledge(message, packet.sender());
            return;
        }
        if (join.received.size() >= MAX_RECEIVED_PER_JOIN) {
            if (!join.overflowReported) {
                join.overflowReported = true;
                warning.accept("LAN join from " + describe(join) + ": too many signals, ignoring further ones");
            }
            return;
        }
        join.received.add(id);
        join.lastActivity = nanoClock.getAsLong();
        acknowledge(message, packet.sender());
        dispatch(message.inner(), packet.recipient(), packet.sender());
    }

    private void acceptOffer(JoinKey key, ReliableMessage message, DatagramPacket packet) throws Exception {
        if (joins.size() >= MAX_JOINS && !joins.containsKey(key)) {
            refuse(key, packet.sender());
            return;
        }
        Join join = startJoin(key, packet.sender(), true);
        join.received.add(new MessageId(message.stream(), message.sequence()));
        acknowledge(message, packet.sender());
        dispatch(message.inner(), packet.recipient(), packet.sender());
        List<EarlySignal> waiting = early.remove(key);
        if (waiting == null) {
            return;
        }
        earlyCount -= waiting.size();
        waiting.sort((first, second) -> Long.compareUnsigned(first.sequence(), second.sequence()));
        for (EarlySignal signal : waiting) {
            if (join.received.add(new MessageId(signal.stream(), signal.sequence()))) {
                dispatch(signal.inner(), packet.recipient(), packet.sender());
            }
        }
    }

    private void keepEarly(JoinKey key, ReliableMessage message, DatagramPacket packet) {
        List<EarlySignal> waiting = early.computeIfAbsent(key, k -> new ArrayList<>());
        boolean kept = waiting.stream().anyMatch(signal -> signal.stream() == message.stream() && signal.sequence() == message.sequence());
        boolean full = earlyCount >= MAX_EARLY_SIGNALS || waiting.size() >= MAX_RECEIVED_PER_JOIN - 1;
        if (!kept && full) {
            if (waiting.isEmpty()) {
                early.remove(key);
            }
            return;
        }
        if (!kept) {
            waiting.add(new EarlySignal(message.stream(), message.sequence(), message.inner(), nanoClock.getAsLong()));
            earlyCount++;
        }
        acknowledge(message, packet.sender());
    }

    private void onPlainMessage(ByteBuf plaintext, InetSocketAddress sender) {
        PlainMessage message = PlainMessage.parse(plaintext.duplicate(), networkId, true);
        if (message == null || !NetherNetConstants.RTC_NEGOTIATION_CONNECT_REQUEST.equals(message.signal().type())) {
            return;
        }
        expireOldEntries();
        JoinKey key = new JoinKey(message.sender(), message.signal().connectionId());
        Join join = joins.get(key);
        if (join != null && !join.closed) {
            info.accept("LAN join request from " + describe(sender, key) + " repeated");
            return;
        }
        if (join != null || joins.size() < MAX_JOINS) {
            startJoin(key, sender, false);
            return;
        }
        String from = describe(sender, key);
        info.accept("LAN join request from " + from);
        if (isNewRefusal(key)) {
            warning.accept("LAN join from " + from + ": " + MAX_JOINS
                + " joins already in progress, so it proceeds without a check that it gets an answer");
        }
    }

    private Join startJoin(JoinKey key, InetSocketAddress sender, boolean reliable) {
        Join join = new Join(key, sender, reliable, nanoClock.getAsLong());
        Join closed = joins.put(key, join);
        if (closed != null) {
            join.received.addAll(closed.received);
            join.pendingSequences.addAll(closed.pendingSequences);
            closed.pendingSequences.forEach(sequence -> pending.get(sequence).join = join);
        }
        info.accept("LAN join request from " + describe(join));
        Channel channel = this.channel;
        if (channel != null) {
            channel.eventLoop().schedule(() -> warnIfUnanswered(join), NO_ANSWER_WARNING_MILLIS, TimeUnit.MILLISECONDS);
        }
        return join;
    }

    private void warnIfUnanswered(Join join) {
        if (!join.answered) {
            warning.accept("LAN join from " + describe(join) + ": no answer was sent within " + NO_ANSWER_WARNING_MILLIS / 1000 + " seconds");
        }
    }

    private void refuse(JoinKey key, InetSocketAddress sender) {
        if (!isNewRefusal(key)) {
            return;
        }
        String from = describe(sender, key);
        info.accept("LAN join request from " + from);
        warning.accept("LAN join from " + from + " refused: " + MAX_JOINS + " joins already in progress");
    }

    private boolean isNewRefusal(JoinKey key) {
        long now = nanoClock.getAsLong();
        if (refused.containsKey(key)) {
            return false;
        }
        if (refused.size() < MAX_REFUSED) {
            refused.put(key, now);
            return true;
        }
        boolean reportedRecently = saturationReported && now - lastSaturationReport < SHORT_MEMORY_NANOS;
        if (reportedRecently) {
            return false;
        }
        saturationReported = true;
        lastSaturationReport = now;
        return true;
    }

    private void onAcknowledgement(ByteBuf plaintext) {
        Acknowledgement ack = Acknowledgement.parse(plaintext);
        if (ack == null || ack.recipient() != networkId || ack.stream() != stream) {
            return;
        }
        PendingSend send = pending.get(ack.sequence());
        if (send == null || send.join.key.peer() != ack.sender()) {
            return;
        }
        pending.remove(ack.sequence());
        send.join.pendingSequences.remove(ack.sequence());
    }

    private void reportIfUnknown(int packetId, InetSocketAddress sender) {
        if (packetId > ID_ACKNOWLEDGEMENT && reportedUnknownIds.add(packetId)) {
            warning.accept("Ignoring LAN packet type " + packetId + " from " + sender.getAddress().getHostAddress()
                + "; this Bedrock version may use a newer LAN protocol");
        }
    }

    private void expireOldEntries() {
        long now = nanoClock.getAsLong();
        joins.values().removeIf(join -> now - join.lastActivity > JOIN_IDLE_NANOS && join.pendingSequences.isEmpty());
        refused.values().removeIf(since -> now - since > SHORT_MEMORY_NANOS);
        Iterator<List<EarlySignal>> lists = early.values().iterator();
        while (lists.hasNext()) {
            List<EarlySignal> waiting = lists.next();
            int before = waiting.size();
            waiting.removeIf(signal -> now - signal.receivedAt() > SHORT_MEMORY_NANOS);
            earlyCount -= before - waiting.size();
            if (waiting.isEmpty()) {
                lists.remove();
            }
        }
    }

    private void acknowledge(ReliableMessage message, InetSocketAddress recipient) {
        ByteBuf ack = Unpooled.buffer(RELIABLE_HEADER_BYTES - INNER_LENGTH_FIELD_BYTES);
        ack.writeShortLE(ID_ACKNOWLEDGEMENT);
        ack.writeLongLE(networkId);
        ack.writeLongLE(HEADER_MARKER);
        ack.writeLongLE(message.sender());
        ack.writeLongLE(message.stream());
        ack.writeLongLE(message.sequence());
        send(encrypt(ack), recipient);
    }

    private ByteBuf reliableMessage(long targetNetworkId, long sequence, String data) {
        byte[] signal = data.getBytes(StandardCharsets.UTF_8);
        ByteBuf inner = Unpooled.buffer(MESSAGE_HEADER_BYTES + signal.length);
        inner.writeShortLE(ID_MESSAGE);
        inner.writeLongLE(networkId);
        inner.writeLongLE(HEADER_MARKER);
        inner.writeLongLE(targetNetworkId);
        inner.writeIntLE(Math.min(signal.length, MAX_DECLARED_SIGNAL_LENGTH));
        inner.writeBytes(signal);

        ByteBuf outer = Unpooled.buffer(RELIABLE_HEADER_BYTES + inner.readableBytes());
        outer.writeShortLE(ID_RELIABLE_MESSAGE);
        outer.writeLongLE(networkId);
        outer.writeLongLE(HEADER_MARKER);
        outer.writeLongLE(targetNetworkId);
        outer.writeLongLE(stream);
        outer.writeLongLE(sequence);
        outer.writeShortLE(INNER_LENGTH_FIELD_BYTES + inner.readableBytes());
        outer.writeBytes(inner);
        inner.release();
        return outer;
    }

    private void dispatch(byte[] inner, InetSocketAddress recipient, InetSocketAddress sender) throws Exception {
        byte[] encrypted = encrypt(Unpooled.wrappedBuffer(inner));
        DatagramPacket unwrapped = new DatagramPacket(Unpooled.wrappedBuffer(encrypted), recipient, sender);
        try {
            super.channelRead0(context, unwrapped);
        } finally {
            unwrapped.release();
        }
    }

    private void send(byte[] packet, InetSocketAddress recipient) {
        Channel channel = this.channel;
        if (channel != null && channel.isActive()) {
            channel.writeAndFlush(new DatagramPacket(Unpooled.wrappedBuffer(packet), recipient));
        }
    }

    private static String describe(Join join) {
        return describe(join.address, join.key);
    }

    private static String describe(InetSocketAddress address, JoinKey key) {
        return address.getAddress().getHostAddress() + " (connection " + key.connectionId() + ")";
    }

    private static @Nullable ByteBuf decrypt(ByteBuf content) {
        try {
            return NetherNetConstants.decryptDiscoveryPacket(content);
        } catch (Exception e) {
            return null;
        }
    }

    private static byte[] encrypt(ByteBuf packet) {
        try {
            return NetherNetConstants.encryptDiscoveryPacket(packet);
        } catch (Exception e) {
            throw new IllegalStateException("Could not encrypt a LAN discovery packet", e);
        } finally {
            packet.release();
        }
    }

    record JoinKey(long peer, String connectionId) {
    }

    private record MessageId(long stream, long sequence) {
    }

    private record EarlySignal(long stream, long sequence, byte[] inner, long receivedAt) {
    }

    private static final class Join {
        private final JoinKey key;
        private final InetSocketAddress address;
        private final boolean reliable;
        private final Set<MessageId> received = new HashSet<>();
        private final Set<Long> pendingSequences = new HashSet<>();
        private long lastActivity;
        private boolean answered;
        private boolean overflowReported;
        private boolean closed;

        private Join(JoinKey key, InetSocketAddress address, boolean reliable, long now) {
            this.key = key;
            this.address = address;
            this.reliable = reliable;
            this.lastActivity = now;
        }
    }

    private static final class PendingSend {
        private Join join;
        private final byte[] packet;
        private int sends;

        private PendingSend(Join join, byte[] packet) {
            this.join = join;
            this.packet = packet;
        }
    }

    record ReliableMessage(long sender, long stream, long sequence, byte[] inner, NetherNetConstants.Signal signal) {
        static @Nullable ReliableMessage parse(ByteBuf buf, long localNetworkId) {
            if (buf.readableBytes() < RELIABLE_HEADER_BYTES) {
                return null;
            }
            buf.skipBytes(2);
            long sender = buf.readLongLE();
            buf.skipBytes(8);
            long recipient = buf.readLongLE();
            long stream = buf.readLongLE();
            long sequence = buf.readLongLE();
            int innerLength = buf.readUnsignedShortLE() - INNER_LENGTH_FIELD_BYTES;
            if (recipient != localNetworkId || innerLength < 0 || innerLength > buf.readableBytes()) {
                return null;
            }
            byte[] inner = new byte[innerLength];
            buf.readBytes(inner);
            PlainMessage message = PlainMessage.parse(Unpooled.wrappedBuffer(inner), localNetworkId, false);
            if (message == null || message.sender() != sender) {
                return null;
            }
            return new ReliableMessage(sender, stream, sequence, inner, message.signal());
        }
    }

    record PlainMessage(long sender, NetherNetConstants.Signal signal) {
        static @Nullable PlainMessage parse(ByteBuf buf, long localNetworkId, boolean acceptBroadcast) {
            if (buf.readableBytes() < MESSAGE_HEADER_BYTES || buf.readUnsignedShortLE() != ID_MESSAGE) {
                return null;
            }
            long sender = buf.readLongLE();
            buf.skipBytes(8);
            long recipient = buf.readLongLE();
            int declaredLength = buf.readIntLE();
            boolean forUs = recipient == localNetworkId || (acceptBroadcast && recipient == 0);
            if (!forUs || declaredLength < 0 || declaredLength > buf.readableBytes()) {
                return null;
            }
            int length = declaredLength < MAX_DECLARED_SIGNAL_LENGTH ? declaredLength : buf.readableBytes();
            String data = buf.readCharSequence(length, StandardCharsets.UTF_8).toString();
            NetherNetConstants.Signal signal = NetherNetConstants.parseSignal(data);
            return signal == null ? null : new PlainMessage(sender, signal);
        }
    }

    record Acknowledgement(long sender, long recipient, long stream, long sequence) {
        static @Nullable Acknowledgement parse(ByteBuf buf) {
            if (buf.readableBytes() < RELIABLE_HEADER_BYTES - INNER_LENGTH_FIELD_BYTES) {
                return null;
            }
            buf.skipBytes(2);
            long sender = buf.readLongLE();
            buf.skipBytes(8);
            long recipient = buf.readLongLE();
            long stream = buf.readLongLE();
            long sequence = buf.readLongLE();
            return new Acknowledgement(sender, recipient, stream, sequence);
        }
    }
}
