package com.example.library;

import com.example.library.model.Loan;
import com.example.library.model.Member;
import com.example.library.model.MemberLoans;
import com.example.library.model.MemberType;
import com.google.protobuf.Timestamp;
import com.google.protobuf.util.JsonFormat;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;


public class LoanDemo {

    public static void main(String[] args) throws Exception {
        Path file = Path.of("member-loans.bin");

        // 1. Build the messages (generated classes are immutable -> builders)
        Instant now = Instant.parse("2026-11-30T10:00:00Z");
        Member member = Member.newBuilder()
                .setMemberId("M-001")
                .setName("Anna Nowak")
                .setEmail("anna.nowak@example.com")
                .setType(MemberType.STUDENT)
                .build();

        MemberLoans original = MemberLoans.newBuilder()
                .setMember(member)
                .addLoans(loan("L-1", "978-0134685991", member, now, Duration.ofDays(14)))
                .addLoans(loan("L-2", "978-0132350884", member, now, Duration.ofDays(30)))
                .build();

        // 2. Serialize to bytes and write them to a file
        byte[] bytes = original.toByteArray();
        Files.write(file, bytes);
        System.out.println("Written " + bytes.length + " bytes to " + file);
        System.out.println("First 32 bytes (hex): "
                + HexFormat.ofDelimiter(" ").formatHex(bytes, 0, Math.min(32, bytes.length)));

        // 3. Read the file and parse the bytes back into a message
        MemberLoans parsed = MemberLoans.parseFrom(Files.readAllBytes(file));
        System.out.println();
        System.out.println("Parsed member: " + parsed.getMember().getName()
                + " (" + parsed.getMember().getType() + ")");
        for (Loan l : parsed.getLoansList()) {
            System.out.println("  loan " + l.getLoanId() + "  isbn=" + l.getIsbn()
                    + "  due=" + toInstant(l.getDueAt()));
        }
        System.out.println("Same as original: " + parsed.equals(original));

        // 4. Same data as JSON (field names are text -> bigger)
        String json = JsonFormat.printer().print(parsed);
        int jsonSize = json.getBytes(StandardCharsets.UTF_8).length;
        System.out.println();
        System.out.println("JSON:");
        System.out.println(json);
        System.out.printf("Size: protobuf %d bytes, JSON %d bytes (protobuf is %.0f%% of JSON)%n",
                bytes.length, jsonSize, 100.0 * bytes.length / jsonSize);
    }

    private static Loan loan(String id, String isbn, Member member, Instant borrowedAt, Duration period) {
        return Loan.newBuilder()
                .setLoanId(id)
                .setIsbn(isbn)
                .setMemberId(member.getMemberId())
                .setBorrowedAt(toTimestamp(borrowedAt))
                .setDueAt(toTimestamp(borrowedAt.plus(period)))
                .build();
    }

    static Timestamp toTimestamp(Instant i) {
        return Timestamp.newBuilder().setSeconds(i.getEpochSecond()).setNanos(i.getNano()).build();
    }

    static Instant toInstant(Timestamp t) {
        return Instant.ofEpochSecond(t.getSeconds(), t.getNanos());
    }
}
