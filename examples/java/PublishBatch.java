import java.io.FileNotFoundException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.util.EnumSet;
import java.util.UUID;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.CreateFlag;
import org.apache.hadoop.fs.FileAlreadyExistsException;
import org.apache.hadoop.fs.FileContext;
import org.apache.hadoop.fs.Options;
import org.apache.hadoop.fs.Path;

/** Publish an immutable batch under its stable HDFS name. */
public final class PublishBatch {
    private static int publish(java.nio.file.Path local, Path target) throws Exception {
        FileContext fs = FileContext.getFileContext(new Configuration());
        target = fs.makeQualified(target);
        if (!"hdfs".equals(target.toUri().getScheme()) || target.getParent() == null) {
            throw new IllegalArgumentException("Expected an HDFS file path");
        }
        Path staged = new Path(target.getParent(), ".pending-" + UUID.randomUUID());
        MessageDigest incoming = MessageDigest.getInstance("SHA-256");
        boolean ownsStage = false;
        try {
            try (InputStream source = new DigestInputStream(Files.newInputStream(local), incoming);
                 OutputStream output = fs.create(staged, EnumSet.of(CreateFlag.CREATE))) {
                ownsStage = true;
                source.transferTo(output);
            }
            try {
                fs.rename(staged, target, Options.Rename.NONE);
                ownsStage = false;
                System.out.println("PUBLISHED");
                return 0;
            } catch (FileAlreadyExistsException exists) {
                MessageDigest stored = MessageDigest.getInstance("SHA-256");
                try (InputStream input = new DigestInputStream(fs.open(target), stored)) {
                    input.transferTo(OutputStream.nullOutputStream());
                }
                if (MessageDigest.isEqual(incoming.digest(), stored.digest())) {
                    System.out.println("ALREADY_PUBLISHED");
                    return 0;
                }
                System.err.println("CONFLICT");
                return 3;
            }
        } finally {
            if (ownsStage) {
                try {
                    fs.delete(staged, false);
                } catch (FileNotFoundException ignored) {
                    // A rename can succeed on the server even if its reply is lost.
                }
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2 || !new Path(args[1]).isAbsolute()) {
            System.err.println("Usage: PublishBatch <local-file> <absolute-hdfs-file>");
            System.exit(2);
        }
        System.exit(publish(java.nio.file.Path.of(args[0]), new Path(args[1])));
    }
}
