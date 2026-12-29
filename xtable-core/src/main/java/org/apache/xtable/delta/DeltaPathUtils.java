/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
 
package org.apache.xtable.delta;

import java.net.URI;
import java.util.Objects;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;

import org.apache.hadoop.fs.Path;

import org.apache.xtable.paths.PathUtils;

/**
 * Shared path resolution for Delta log actions. Used by both Delta Standalone and Delta Kernel
 * implementations.
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public class DeltaPathUtils {

  /**
   * Resolves the path of an AddFile or RemoveFile action against the table base path.
   *
   * <p>Delta allows the path to be relative to the table root or absolute (see PROTOCOL.md). An
   * absolute path (one with a URI scheme, e.g. s3://, hdfs://, file://, or starting with the
   * separator) must be used as-is: concatenating it onto the table base path would point at a
   * non-existent location and silently drop records from the converted table.
   *
   * @param tableBasePath the table base path
   * @param dataFilePath the path recorded in the Delta log (relative or absolute), URI-encoded as
   *     the Delta protocol stores it
   * @return the full absolute path to the file, decoded
   */
  public static String getFullPathToFile(String tableBasePath, String dataFilePath) {
    URI uri = URI.create(dataFilePath);
    if (uri.isAbsolute() || dataFilePath.startsWith(Path.SEPARATOR)) {
      return new Path(uri).toString();
    }
    return tableBasePath.endsWith(Path.SEPARATOR)
        ? tableBasePath + uri.getPath()
        : tableBasePath + Path.SEPARATOR + uri.getPath();
  }

  /**
   * Returns the path to record in an AddFile or RemoveFile action for a data file.
   *
   * <p>A file under the table base path is recorded relative to it, since relative paths seem more
   * commonly supported by query engines. A file outside the base path, for example one written to a
   * separate data location of an Iceberg source, is recorded with its absolute path, since a
   * relative path cannot point to it.
   *
   * @param tableBasePath the table base path
   * @param dataFilePath the path to the data file, relative or absolute
   * @return the path to record in the Delta log, URI-encoded as the Delta protocol expects
   */
  public static String getPathForDeltaLog(String tableBasePath, String dataFilePath) {
    URI base = new Path(tableBasePath).toUri();
    URI file = new Path(dataFilePath).toUri();
    if (file.isAbsolute() && !isUnderBasePath(base, file)) {
      return file.toString();
    }
    // encode ':' so that a relative path can't be read as one with a scheme
    return PathUtils.getRelativePath(
        file.getRawPath().replace(":", "%3A"), base.getRawPath().replace(":", "%3A"));
  }

  /**
   * Returns the key used to match a data file across snapshots, without changing the path that is
   * written to the Delta log. The key is the authority and path of the file without the scheme, so
   * aliases such as s3, s3a and s3n name the same file. This matches the base path check in {@link
   * #getPathForDeltaLog}.
   *
   * @param path the absolute or relative path to the data file
   * @return the key for the file
   */
  public static String fileIdentity(String path) {
    if (!path.contains(":")) {
      return path;
    }
    URI uri = new Path(path).toUri();
    return uri.getAuthority() == null ? uri.getPath() : "//" + uri.getAuthority() + uri.getPath();
  }

  private static boolean isUnderBasePath(URI base, URI file) {
    // compare without the scheme to handle differences like s3 vs s3a
    return Objects.equals(base.getAuthority(), file.getAuthority())
        && file.getPath().startsWith(base.getPath() + Path.SEPARATOR);
  }
}
