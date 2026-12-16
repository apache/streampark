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

package org.apache.streampark.console.core.response.flink;

import lombok.Getter;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Result of one {@code POST /flink/env/syncHdfs} run.
 *
 * <p>The local {@code lib/} and {@code plugins/} of the environment's FLINK_HOME are compared file
 * by file against {@code <remote workspace>/flink/<flink-home-name>}; the report lists what was
 * uploaded, what was already up to date, and what failed. Files that exist only in the remote copy
 * are left untouched.
 */
@Getter
public class SyncHdfsReport implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String flinkName;
    private final String remotePath;
    private final boolean force;
    private final List<String> added = new ArrayList<>();
    private final List<String> updated = new ArrayList<>();
    private final List<String> skipped = new ArrayList<>();
    private final Map<String, String> failed = new LinkedHashMap<>();

    public SyncHdfsReport(String flinkName, String remotePath, boolean force) {
        this.flinkName = flinkName;
        this.remotePath = remotePath;
        this.force = force;
    }

    /** Records a file uploaded because the remote copy did not exist. */
    public void added(String file) {
        added.add(file);
    }

    /** Records a file uploaded because the remote copy differed. */
    public void updated(String file) {
        updated.add(file);
    }

    /** Records a file that already matches the remote copy. */
    public void skipped(String file) {
        skipped.add(file);
    }

    /** Records a file that could not be uploaded; the run continues with the remaining files. */
    public void failed(String file, String reason) {
        failed.put(file, reason);
    }
}
