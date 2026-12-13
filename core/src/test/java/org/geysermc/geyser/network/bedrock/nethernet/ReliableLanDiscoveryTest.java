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
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.channel.socket.DatagramPacket;
import org.cloudburstmc.netty.channel.nethernet.NetherNetConstants;
import org.cloudburstmc.netty.channel.nethernet.signaling.NetherNetDiscovery;
import org.cloudburstmc.netty.channel.nethernet.signaling.PongData;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReliableLanDiscoveryTest {
    private static final long SERVER_ID = 0x4648b64f52ffd4c6L;
    private static final long CONSOLE_ID = 0x16caebbf81282464L;
    private static final long OTHER_CONSOLE_ID = 0x0123456789abcdefL;
    private static final long CONSOLE_STREAM = 0xf01809ed7ed45310L;
    private static final String BDS_ACKNOWLEDGEMENT_OF_SEQUENCE_7 =
        "0400c6d4ff524fb648460100000000000000642428 81bfebca161053d47eed0918f00700000000000000".replace(" ", "");
    private static final InetSocketAddress CONSOLE = new InetSocketAddress("192.168.1.200", 7551);
    private static final InetSocketAddress SERVER = new InetSocketAddress("192.168.1.150", 7551);
    private static final String OFFER = "CONNECTREQUEST 42 v=0\r\nm=application 60815 UDP/DTLS/SCTP webrtc-datachannel\r\n";
    private static final String CANDIDATE = "CANDIDATEADD 42 candidate:1 1 udp 2122260223 192.168.1.200 60815 typ host";
    private static final String ANSWER = "CONNECTRESPONSE 42 v=0\r\na=setup:active\r\n";

    private final List<String> infos = new ArrayList<>();
    private final List<String> warnings = new ArrayList<>();
    private final List<String> offers = new ArrayList<>();
    private final List<String> signals = new ArrayList<>();
    private ReliableLanDiscovery discovery;
    private EmbeddedChannel channel;

    @BeforeEach
    void setUp() throws Exception {
        discovery = new ReliableLanDiscovery(SERVER_ID, infos::add, warnings::add, message -> { }, System::nanoTime);
        discovery.setNewConnectionHandler((connectionId, remoteNetworkId, offer, address, player) -> {
            offers.add(offer);
            discovery.registerSignalHandler(connectionId, signals::add);
        });
        channel = new EmbeddedChannel(discovery);
        Field libraryChannel = NetherNetDiscovery.class.getDeclaredField("channel");
        libraryChannel.setAccessible(true);
        libraryChannel.set(discovery, channel);
    }

    @Test
    void wrappedOfferIsAcknowledgedLikeBdsAndReachesTheLibraryOnce() {
        receive(reliable(CONSOLE_ID, 7, OFFER));
        receive(reliable(CONSOLE_ID, 7, OFFER));

        assertEquals(List.of(BDS_ACKNOWLEDGEMENT_OF_SEQUENCE_7, BDS_ACKNOWLEDGEMENT_OF_SEQUENCE_7), sentHex());
        assertEquals(1, offers.size());
        assertTrue(OFFER.endsWith(offers.get(0)));
        assertEquals(List.of("LAN join request from 192.168.1.200 (connection 42)"), infos);
    }

    @Test
    void answerToWrappedOfferIsResentUntilItsOwnConsoleAcknowledgesIt() {
        receive(reliable(CONSOLE_ID, 7, OFFER));
        drainSent();

        discovery.sendSignal(CONSOLE, CONSOLE_ID, ANSWER);
        ByteBuf answer = decrypt(sent().get(0));
        assertEquals(ReliableLanDiscovery.ID_RELIABLE_MESSAGE, answer.readUnsignedShortLE());
        answer.skipBytes(8 + 8 + 8);
        long stream = answer.readLongLE();
        long sequence = answer.readLongLE();

        receive(acknowledgement(OTHER_CONSOLE_ID, stream, sequence));
        advance(105);
        advance(200);
        assertEquals(2, sent().size());

        receive(acknowledgement(CONSOLE_ID, stream, sequence));
        advance(10_000);
        assertEquals(0, sent().size());
        assertTrue(warnings.isEmpty());
    }

    @Test
    void unacknowledgedAnswerIsSentEightTimesThenReported() {
        receive(reliable(CONSOLE_ID, 7, OFFER));
        drainSent();

        discovery.sendSignal(CONSOLE, CONSOLE_ID, ANSWER);
        int sends = sent().size();
        for (long gap : ReliableLanDiscovery.RESEND_GAPS_MILLIS) {
            advance(gap);
            sends += sent().size();
        }
        advance(ReliableLanDiscovery.GIVE_UP_AFTER_LAST_SEND_MILLIS);

        assertEquals(8, sends);
        assertEquals(List.of("LAN join from 192.168.1.200 (connection 42): the console never acknowledged our answer after 8 sends"), warnings);
    }

    @Test
    void candidateArrivingBeforeItsOfferIsDeliveredAfterIt() {
        receive(reliable(CONSOLE_ID, 8, CANDIDATE));
        receive(reliable(CONSOLE_ID, 7, OFFER));

        assertEquals(1, offers.size());
        assertEquals(List.of(CANDIDATE), signals);
    }

    @Test
    void joinWithoutAnswerIsReported() {
        receive(reliable(CONSOLE_ID, 7, OFFER));

        advance(ReliableLanDiscovery.NO_ANSWER_WARNING_MILLIS);

        assertEquals(List.of("LAN join from 192.168.1.200 (connection 42): no answer was sent within 5 seconds"), warnings);
    }

    @Test
    void olderConsolesKeepPlainDiscoveryAndSignals() {
        discovery.setPongData(new PongData.Builder().setServerName("Rodzinna").build());
        receive(discoveryRequest(CONSOLE_ID));
        assertEquals(NetherNetConstants.ID_DISCOVERY_RESPONSE, decrypt(sent().get(0)).readUnsignedShortLE());

        String longOffer = OFFER + "a=candidate:x\r\n".repeat(100);
        receive(plain(CONSOLE_ID, longOffer));
        assertEquals(1, offers.size());
        assertTrue(longOffer.endsWith(offers.get(0)));

        discovery.sendSignal(CONSOLE, CONSOLE_ID, ANSWER);
        assertEquals(ReliableLanDiscovery.ID_MESSAGE, decrypt(sent().get(0)).readUnsignedShortLE());
        advance(ReliableLanDiscovery.NO_ANSWER_WARNING_MILLIS);
        assertEquals(0, sent().size());
        assertTrue(warnings.isEmpty());
    }

    @Test
    void offerReusingAnotherConsolesConnectionIdIsAcknowledged() {
        receive(reliable(CONSOLE_ID, 7, OFFER));
        discovery.unregisterSignalHandler("42");
        drainSent();

        receive(reliable(OTHER_CONSOLE_ID, 7, OFFER));

        assertEquals(ReliableLanDiscovery.ID_ACKNOWLEDGEMENT, decrypt(sent().get(0)).readUnsignedShortLE());
        assertEquals(2, offers.size());
    }

    @Test
    void refusalAfterRefusalMemoryFillsIsStillReported() {
        for (int console = 1; console <= ReliableLanDiscovery.MAX_JOINS + ReliableLanDiscovery.MAX_REFUSED + 1; console++) {
            receive(reliable(console, 7, OFFER));
        }

        long refusals = warnings.stream().filter(warning -> warning.contains("refused")).count();
        assertEquals(ReliableLanDiscovery.MAX_REFUSED + 1, refusals);
    }

    @Test
    void repeatedPlainOfferDoesNotRaiseFalseNoAnswerWarning() {
        receive(plain(CONSOLE_ID, OFFER));
        receive(plain(CONSOLE_ID, OFFER));

        discovery.sendSignal(CONSOLE, CONSOLE_ID, ANSWER);
        advance(ReliableLanDiscovery.NO_ANSWER_WARNING_MILLIS);

        assertTrue(warnings.isEmpty());
    }

    @Test
    void laterOfferForAdmittedJoinKeepsItsReplyFormat() {
        receive(plain(CONSOLE_ID, OFFER));
        receive(reliable(CONSOLE_ID, 9, OFFER));
        drainSent();

        discovery.sendSignal(CONSOLE, CONSOLE_ID, ANSWER);

        assertEquals(ReliableLanDiscovery.ID_MESSAGE, decrypt(sent().get(0)).readUnsignedShortLE());
    }

    @Test
    void plainOfferReopeningAClosedWrappedConnectionGetsPlainAnswers() {
        receive(reliable(CONSOLE_ID, 7, OFFER));
        discovery.unregisterSignalHandler("42");
        receive(plain(CONSOLE_ID, OFFER));
        receive(reliable(CONSOLE_ID, 7, OFFER));
        drainSent();

        discovery.sendSignal(CONSOLE, CONSOLE_ID, ANSWER);

        assertEquals(ReliableLanDiscovery.ID_MESSAGE, decrypt(sent().get(0)).readUnsignedShortLE());
        assertEquals(2, offers.size());
    }

    @Test
    void repeatedPlainOfferIsLoggedWithItsOwnAddress() {
        receive(plain(CONSOLE_ID, OFFER));
        channel.writeInbound(new DatagramPacket(Unpooled.wrappedBuffer(encrypt(plain(CONSOLE_ID, OFFER))), SERVER,
            new InetSocketAddress("192.168.1.201", 7551)));

        assertEquals("LAN join request from 192.168.1.201 (connection 42) repeated", infos.get(1));
    }

    @Test
    void laterOfferForAdmittedJoinKeepsItsPendingAllowance() {
        receive(reliable(CONSOLE_ID, 7, OFFER));
        for (int send = 0; send < ReliableLanDiscovery.MAX_PENDING_PER_JOIN; send++) {
            discovery.sendSignal(CONSOLE, CONSOLE_ID, ANSWER);
        }
        receive(reliable(CONSOLE_ID, 9, OFFER));

        discovery.sendSignal(CONSOLE, CONSOLE_ID, ANSWER);

        assertTrue(warnings.stream().anyMatch(warning -> warning.contains("too many signals awaiting acknowledgement")));
    }

    private void receive(ByteBuf plaintext) {
        byte[] encrypted = encrypt(plaintext);
        channel.writeInbound(new DatagramPacket(Unpooled.wrappedBuffer(encrypted), SERVER, CONSOLE));
    }

    private void advance(long millis) {
        channel.advanceTimeBy(millis, TimeUnit.MILLISECONDS);
        channel.runScheduledPendingTasks();
    }

    private List<DatagramPacket> sent() {
        List<DatagramPacket> packets = new ArrayList<>();
        DatagramPacket packet;
        while ((packet = channel.readOutbound()) != null) {
            packets.add(packet);
        }
        return packets;
    }

    private void drainSent() {
        sent();
    }

    private List<String> sentHex() {
        return sent().stream().map(packet -> ByteBufUtil.hexDump(decrypt(packet))).toList();
    }

    private static ByteBuf decrypt(DatagramPacket packet) {
        try {
            return NetherNetConstants.decryptDiscoveryPacket(packet.content());
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private static byte[] encrypt(ByteBuf plaintext) {
        try {
            return NetherNetConstants.encryptDiscoveryPacket(plaintext);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private static ByteBuf discoveryRequest(long sender) {
        ByteBuf buf = Unpooled.buffer();
        buf.writeShortLE(NetherNetConstants.ID_DISCOVERY_REQUEST);
        buf.writeLongLE(sender);
        buf.writeLongLE(ReliableLanDiscovery.HEADER_MARKER);
        return buf;
    }

    private static ByteBuf plain(long sender, String signal) {
        byte[] data = signal.getBytes(StandardCharsets.UTF_8);
        ByteBuf buf = Unpooled.buffer();
        buf.writeShortLE(ReliableLanDiscovery.ID_MESSAGE);
        buf.writeLongLE(sender);
        buf.writeLongLE(ReliableLanDiscovery.HEADER_MARKER);
        buf.writeLongLE(SERVER_ID);
        buf.writeIntLE(Math.min(data.length, 1140));
        buf.writeBytes(data);
        return buf;
    }

    private static ByteBuf reliable(long sender, long sequence, String signal) {
        ByteBuf inner = plain(sender, signal);
        ByteBuf buf = Unpooled.buffer();
        buf.writeShortLE(ReliableLanDiscovery.ID_RELIABLE_MESSAGE);
        buf.writeLongLE(sender);
        buf.writeLongLE(ReliableLanDiscovery.HEADER_MARKER);
        buf.writeLongLE(SERVER_ID);
        buf.writeLongLE(CONSOLE_STREAM);
        buf.writeLongLE(sequence);
        buf.writeShortLE(2 + inner.readableBytes());
        buf.writeBytes(inner);
        return buf;
    }

    private static ByteBuf acknowledgement(long sender, long stream, long sequence) {
        ByteBuf buf = Unpooled.buffer();
        buf.writeShortLE(ReliableLanDiscovery.ID_ACKNOWLEDGEMENT);
        buf.writeLongLE(sender);
        buf.writeLongLE(ReliableLanDiscovery.HEADER_MARKER);
        buf.writeLongLE(SERVER_ID);
        buf.writeLongLE(stream);
        buf.writeLongLE(sequence);
        return buf;
    }
}
