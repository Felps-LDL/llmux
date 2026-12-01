package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// Prazo para alcançar o banco na subida: no compose, o healthcheck já garantiu
	// que ele está pronto, então esperar mais só atrasaria um erro de configuração.
	connectTimeout = 10 * time.Second
	// O mesmo limite da trava das migrations (ver migrate): uma réplica pode esperar
	// outra terminar de migrar, e o gateway e o worker podem subir juntos.
	migrateTimeout = 5 * time.Minute
)

// Open conecta ao Postgres e aplica as migrations. O gateway e o worker chamam na
// subida, e os dois migram: quem subir primeiro cria as tabelas, e a trava faz o
// outro esperar. Usa prazos próprios, porque o contexto do processo só significa
// "encerrar".
func Open(databaseURL string) (*pgxpool.Pool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), connectTimeout)
	defer cancel()
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return nil, fmt.Errorf("store: configurando o banco: %w", err)
	}
	// pgxpool.New não conecta; sem o Ping, um banco fora do ar só apareceria no
	// primeiro uso.
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("store: conectando ao banco: %w", err)
	}

	migrateCtx, cancelMigrate := context.WithTimeout(context.Background(), migrateTimeout)
	defer cancelMigrate()
	if err := Migrate(migrateCtx, pool); err != nil {
		pool.Close()
		return nil, err
	}
	return pool, nil
}
