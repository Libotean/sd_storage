package ro.ubm.sd.common;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

// mesajele se scriu si se citesc din memorie, fara conexiune TCP
class ProtocolTest {
    // SHA-256 pentru textul "abc", din standardul FIPS 180
    private static final String SHA_ABC = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";

    @TempDir
    Path dir; // director temporar, sters de JUnit dupa test

    @Test
    void numeleCuSpatiiRamaneIntreg() throws IOException {
        ByteArrayOutputStream sent = new ByteArrayOutputStream();
        Protocol.writeHeader(new DataOutputStream(sent), "ALLOCATE 10 raport  final.pdf");

        String[] h = Protocol.readHeader(new DataInputStream(new ByteArrayInputStream(sent.toByteArray())));

        assertEquals("ALLOCATE", h[0]);
        assertEquals("10", h[1]);
        assertEquals("raport  final.pdf", Protocol.rest(h, 2));
    }

    @Test
    void seCitescExactOctetiiAnuntati() throws IOException {
        ByteArrayInputStream in = new ByteArrayInputStream("abcURMATORUL".getBytes());
        Path target = dir.resolve("primit");

        assertEquals(SHA_ABC, Protocol.receiveBytes(in, 3, target));
        assertEquals("abc", Files.readString(target));
        assertArrayEquals("URMATORUL".getBytes(), in.readAllBytes()); // restul ramane necitit
    }

    @Test
    void conexiuneaIntreruptaEsteEroare() {
        ByteArrayInputStream in = new ByteArrayInputStream("abc".getBytes());

        assertThrows(EOFException.class, () -> Protocol.receiveBytes(in, 10, dir.resolve("primit")));
    }
}
