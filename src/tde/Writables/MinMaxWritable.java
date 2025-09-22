package tde.Writables;

import org.apache.hadoop.io.FloatWritable;
import org.apache.hadoop.io.Writable;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

public class MinMaxWritable extends FloatWritable implements Writable {
    private float min;
    private float max;

    public MinMaxWritable() {
        this.min = Float.MAX_VALUE;
        this.max = Float.MIN_VALUE;
    }

    public MinMaxWritable(float min, float max) {
        this.min = min;
        this.max = max;
    }

    public float getMin() {
        return min;
    }

    public void setMin(float min) {
        this.min = min;
    }

    public float getMax() {
        return max;
    }

    public void setMax(float max) {
        this.max = max;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeFloat(min);
        out.writeFloat(max);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        min = in.readFloat();
        max = in.readFloat();
    }
    @Override
    public String toString() {
        return String.format("Min: %.2f Max: %.2f", min, max);
    }
}