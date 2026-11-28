-- Banco ETL: checkpoint por grupo e auditoria de cada carga.
CREATE SCHEMA IF NOT EXISTS etl;

-- Checkpoint por grupo de extração: cada grupo avança sozinho, depois da sua carga no DW.
CREATE TABLE IF NOT EXISTS etl.controle (
    grupo text PRIMARY KEY,
    versao bigint NOT NULL,
    identidade_origem text NOT NULL,
    execucao_id uuid NOT NULL,
    atualizado_em timestamptz NOT NULL DEFAULT now()
);
-- Auditoria: uma linha por grupo em cada execução (linhas na stage e gravadas no DW).
CREATE TABLE IF NOT EXISTS etl.carga (
    execucao_id uuid NOT NULL,
    grupo text NOT NULL,
    modo text NOT NULL CHECK (modo IN ('completa','incremental')),
    versao_de bigint,
    versao_ate bigint NOT NULL,
    linhas_stage integer NOT NULL,
    linhas_gravadas integer NOT NULL,
    carregado_em timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (execucao_id, grupo)
);

-- Interrompe a transação com uma mensagem clara quando uma regra não é atendida.
CREATE OR REPLACE FUNCTION etl.exigir(condicao boolean, mensagem text) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    IF condicao IS NOT TRUE THEN
        RAISE EXCEPTION '%', mensagem;
    END IF;
END $$;

-- Chamada depois do commit no DW: registra a auditoria e avança o checkpoint do grupo.
CREATE OR REPLACE FUNCTION etl.registrar_carga(p_grupo text, p_gravadas integer) RETURNS integer
LANGUAGE plpgsql AS $$
DECLARE l stage.lote%ROWTYPE;
BEGIN
    SELECT * INTO l FROM stage.lote WHERE grupo = p_grupo;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Lote do grupo % ausente na stage.', p_grupo;
    END IF;
    INSERT INTO etl.carga(execucao_id, grupo, modo, versao_de, versao_ate, linhas_stage, linhas_gravadas)
    VALUES (l.execucao_id, p_grupo, CASE WHEN l.versao_de IS NULL THEN 'completa' ELSE 'incremental' END,
            l.versao_de, l.versao_ate, l.linhas, p_gravadas)
    ON CONFLICT (execucao_id, grupo) DO UPDATE
        SET linhas_gravadas = EXCLUDED.linhas_gravadas, carregado_em = now();
    INSERT INTO etl.controle(grupo, versao, identidade_origem, execucao_id)
    VALUES (p_grupo, l.versao_ate, l.identidade_origem, l.execucao_id)
    ON CONFLICT (grupo) DO UPDATE
        SET versao = EXCLUDED.versao, identidade_origem = EXCLUDED.identidade_origem,
            execucao_id = EXCLUDED.execucao_id, atualizado_em = now();
    RETURN p_gravadas;
END $$;
