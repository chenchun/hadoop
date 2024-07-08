package org.apache.hadoop.fs;

/**
 * Stat only for inode file.
 */
public class FileStat {
    // file len
    private long fileLen;
    private int blockNum;
    private int replication;

    public long getFileLen() {
        return fileLen;
    }

    public FileStat setFileLen(long fileLen) {
        this.fileLen = fileLen;
        return this;
    }

    public int getBlockNum() {
        return blockNum;
    }

    public FileStat setBlockNum(int blockNum) {
        this.blockNum = blockNum;
        return this;
    }

    public int getReplication() {
        return replication;
    }

    public FileStat setReplication(int replication) {
        this.replication = replication;
        return this;
    }

    @Override
    public String toString() {
        return String.format("%d,%d,%d", fileLen, fileLen * replication, blockNum);
    }
}
