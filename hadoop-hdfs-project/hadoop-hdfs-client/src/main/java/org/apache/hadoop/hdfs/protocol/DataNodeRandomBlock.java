package org.apache.hadoop.hdfs.protocol;

import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.classification.InterfaceStability;

@InterfaceAudience.Private
@InterfaceStability.Evolving
public class DataNodeRandomBlock {
    private final DatanodeLocalInfo localInfo;
    private final Block block;
    private final byte[] blockBytes;

    public DataNodeRandomBlock(DatanodeLocalInfo localInfo, Block block,  byte[] blockBytes) {
        this.block = block;
        this.localInfo = localInfo;
        this.blockBytes = blockBytes;
    }

    /** A formatted string for printing the status of the DataNode. */
    public String getBlockDetailReport() {
        return ("block: " + block)
                + ", datanodeInfo: " + localInfo.getDatanodeLocalReport() +
                ", reading bytes size is " + blockBytes.length;
    }

    public Block getBlock() {
        return block;
    }

    public byte[] getBlockBytes() {
        return blockBytes;
    }

    public DatanodeLocalInfo getLocalInfo() {
        return localInfo;
    }
}
