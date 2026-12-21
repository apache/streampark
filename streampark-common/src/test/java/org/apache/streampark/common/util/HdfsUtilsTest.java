/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.streampark.common.util;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class HdfsUtilsTest {

    @Test
    void writeUtfToLocalWritesRecord(@TempDir Path dir) throws IOException {
        Path local = dir.resolve("out.txt");
        HdfsUtils.writeUtfToLocal(new DataInputStream(new ByteArrayInputStream(utf("hello"))), local.toString());
        assertEquals("hello", new String(Files.readAllBytes(local), StandardCharsets.UTF_8));
    }

    @Test
    void writeUtfToLocalKeepsExistingFileOnTruncatedInput(@TempDir Path dir) throws IOException {
        Path local = dir.resolve("out.txt");
        Files.write(local, "original".getBytes(StandardCharsets.UTF_8));
        byte[] record = utf("new content");
        byte[] truncated = Arrays.copyOf(record, record.length - 3);

        assertThrows(
            EOFException.class,
            () -> HdfsUtils.writeUtfToLocal(
                new DataInputStream(new ByteArrayInputStream(truncated)), local.toString()));
        assertEquals("original", new String(Files.readAllBytes(local), StandardCharsets.UTF_8));
    }

    private static byte[] utf(String s) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeUTF(s);
        }
        return bytes.toByteArray();
    }
}
