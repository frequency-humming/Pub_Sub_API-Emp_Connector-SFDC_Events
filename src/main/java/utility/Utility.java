package utility;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Utility {

    private static final Logger logger = LoggerFactory.getLogger(Utility.class);

    public static void logMemoryUsage(String context) {
        Runtime runtime = Runtime.getRuntime();
        long usedMemory = (runtime.totalMemory() - runtime.freeMemory()) / (1024 * 1024);
        long maxMemory = runtime.maxMemory() / (1024 * 1024);

        logger.info("{} - Memory: {}MB / {}MB ({}% used)", context, usedMemory, maxMemory, (usedMemory * 100 / maxMemory));
    }

    public static String formatFileSize(long bytes) {
        if (bytes < 1024) return bytes + " B";
        int exp = (int) (Math.log(bytes) / Math.log(1024));
        String pre = "KMGTPE".charAt(exp-1) + "";
        return String.format("%.1f %sB", bytes / Math.pow(1024, exp), pre);
    }


}
