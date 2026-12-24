package uttarakhand.spark;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.OutputStream;
import java.util.Arrays;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.fs.permission.FsPermission;

/**
 * Windows local FileSystem adapter for Apache Spark when HADOOP_HOME / winutils.exe
 * / hadoop.dll are absent. Delegates all file I/O to Hadoop's RawLocalFileSystem and
 * avoids only native winutils/hadoop.dll POSIX permission and access0 calls (standard
 * Windows NTFS ACLs remain enforced by the operating system).
 *
 * Activated automatically on Windows only when winutils.exe is unavailable.
 * Linux, macOS, Databricks, and Windows hosts with HADOOP_HOME use Spark's default FS.
 */
public class WindowsBareLocalFileSystem extends LocalFileSystem {
    public WindowsBareLocalFileSystem() {
        super(new WindowsBareRawLocalFileSystem());
    }

    static class WindowsBareRawLocalFileSystem extends RawLocalFileSystem {
        @Override
        public void setPermission(Path p, FsPermission permission) throws IOException {
            // Skip POSIX chmod via winutils.exe on Windows dev environments.
        }

        @Override
        public void setOwner(Path p, String username, String groupname) throws IOException {
            // Skip POSIX chown via winutils.exe on Windows dev environments.
        }

        @Override
        protected boolean mkOneDirWithMode(
                Path p, File p2f, FsPermission permission) throws IOException {
            return super.mkOneDirWithMode(p, p2f, null);
        }

        @Override
        protected OutputStream createOutputStreamWithMode(
                Path f, boolean append, FsPermission permission) throws IOException {
            return super.createOutputStreamWithMode(f, append, null);
        }

        @Override
        public FileStatus[] listStatus(Path f) throws IOException {
            File localf = pathToFile(f);
            if (!localf.exists()) {
                throw new FileNotFoundException("File " + f + " does not exist");
            }
            if (localf.isFile()) {
                return new FileStatus[] { getFileStatus(f) };
            }
            String[] names = localf.list();
            if (names == null) {
                return null;
            }
            FileStatus[] results = new FileStatus[names.length];
            int j = 0;
            for (String name : names) {
                try {
                    results[j] = getFileStatus(new Path(f, new Path(null, null, name)));
                    j++;
                } catch (FileNotFoundException e) {
                    // Ignore files removed concurrently during directory scan.
                }
            }
            return j == names.length ? results : Arrays.copyOf(results, j);
        }
    }
}
