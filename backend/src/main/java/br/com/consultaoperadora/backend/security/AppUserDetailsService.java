package br.com.consultaoperadora.backend.security;

import br.com.consultaoperadora.backend.entity.AppUserEntity;
import br.com.consultaoperadora.backend.repository.AppUserRepository;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.core.userdetails.UsernameNotFoundException;
import org.springframework.stereotype.Service;

/** Carrega credenciais e papeis (ROLE_ADMIN / ROLE_USER) do banco para o login. */
@Service
public class AppUserDetailsService implements UserDetailsService {

    private final AppUserRepository users;

    public AppUserDetailsService(AppUserRepository users) {
        this.users = users;
    }

    @Override
    public UserDetails loadUserByUsername(String username) {
        AppUserEntity user = users.findByUsernameIgnoreCase(username == null ? "" : username.trim())
                .orElseThrow(() -> new UsernameNotFoundException("Usuario nao encontrado: " + username));
        return User.withUsername(user.getUsername())
                .password(user.getPasswordHash())
                .authorities(user.roleList().toArray(String[]::new))
                .disabled(!user.isAtivo())
                .build();
    }
}
