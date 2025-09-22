package tde.Writables;

import org.apache.hadoop.io.Writable;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

public class TransacaoWritable implements Writable {
    private String pais;
    private float valor;
    private float quantidade;

    public float getValorPorItem() {
        return valorPorItem;
    }

    public void setValorPorItem(float valorPorItem) {
        this.valorPorItem = valorPorItem;
    }

    private float valorPorItem;


    public String getPais() {
        return pais;
    }

    public void setPais(String pais) {
        this.pais = pais;
    }

    public float getValor() {
        return valor;
    }

    public void setValor(float valor) {
        this.valor = valor;
    }

    public float getQuantidade() {
        return quantidade;
    }

    public void setQuantidade(float quantidade) {
        this.quantidade = quantidade;
    }


    public TransacaoWritable() {}

    public TransacaoWritable(String pais, float valor, float quantidade) {
        this.pais = pais;
        this.valor = valor;
        this.quantidade = quantidade;
        this.valorPorItem = quantidade != 0 ? valor / quantidade : 0;
    }


    @Override
    public void write(DataOutput out) throws IOException {
        out.writeUTF(pais);
        out.writeFloat(valor);
        out.writeFloat(quantidade);
        out.writeFloat(valorPorItem);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        pais = in.readUTF();
        valor = in.readFloat();
        quantidade = in.readFloat();
        valorPorItem = in.readFloat();
    }

    @Override
    public String toString() {
        return String.format("País: %s, Preço: %.2f, Quantidade: %.2f, Valor por item: %.2f",
                pais, valor, quantidade, valorPorItem);
    }
}